use std::io;
use std::io::Cursor;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow::record_batch::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::error::DataFusionError;
use datafusion::physical_plan::{RecordBatchStream, SendableRecordBatchStream};
use futures::Stream;
use futures::StreamExt;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncodedRecordBatchStream {
    pub bytes: Vec<u8>,
    pub rows: u64,
}

pub struct DecodedRecordBatchStream {
    pub stream: SendableRecordBatchStream,
    pub rows: u64,
}

pub async fn encode_record_batch_stream(
    stream: SendableRecordBatchStream,
) -> Result<Vec<u8>, io::Error> {
    encode_record_batch_stream_with_stats(stream)
        .await
        .map(|encoded| encoded.bytes)
}

pub async fn encode_record_batch_stream_with_stats(
    mut stream: SendableRecordBatchStream,
) -> Result<EncodedRecordBatchStream, io::Error> {
    let schema = stream.schema();
    let mut rows = 0u64;
    let mut bytes = Vec::new();
    let options = IpcWriteOptions::default();
    let mut writer = StreamWriter::try_new_with_options(&mut bytes, schema.as_ref(), options)
        .map_err(|err| io::Error::other(err.to_string()))?;
    while let Some(batch_result) = stream.next().await {
        let batch = batch_result.map_err(|err| io::Error::other(err.to_string()))?;
        rows = rows.saturating_add(batch.num_rows() as u64);
        writer
            .write(&batch)
            .map_err(|err| io::Error::other(err.to_string()))?;
    }
    writer
        .finish()
        .map_err(|err| io::Error::other(err.to_string()))?;
    drop(writer);
    Ok(EncodedRecordBatchStream { bytes, rows })
}

pub fn encode_record_batches(batches: &[RecordBatch]) -> Result<Vec<u8>, io::Error> {
    let schema = batches
        .first()
        .map(|batch| batch.schema())
        .unwrap_or_else(|| Arc::new(arrow_schema::Schema::empty()));
    let mut bytes = Vec::new();
    let options = IpcWriteOptions::default();
    let mut writer = StreamWriter::try_new_with_options(&mut bytes, &schema, options)
        .map_err(|err| io::Error::other(err.to_string()))?;
    for batch in batches {
        writer
            .write(batch)
            .map_err(|err| io::Error::other(err.to_string()))?;
    }
    writer
        .finish()
        .map_err(|err| io::Error::other(err.to_string()))?;
    Ok(bytes)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncodedSinkChunk {
    pub bytes: Vec<u8>,
    pub rows: u64,
}

/// Encode `batches` into one or more Arrow IPC streams, each ≤ `max_bytes`.
///
/// Grouped sink frames are independent IPC streams. A single RecordBatch that
/// encodes larger than `max_bytes` is sliced by row. One row over the bound is
/// fail-closed.
pub fn encode_record_batches_within_bound(
    batches: &[RecordBatch],
    max_bytes: usize,
) -> Result<Vec<EncodedSinkChunk>, io::Error> {
    if max_bytes == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "grouped sink chunk bound must be greater than 0",
        ));
    }
    let batches: Vec<RecordBatch> = batches
        .iter()
        .filter(|batch| batch.num_rows() > 0)
        .cloned()
        .collect();
    if batches.is_empty() {
        return Ok(Vec::new());
    }
    encode_owned_batches_within_bound(batches, max_bytes)
}

fn encode_owned_batches_within_bound(
    batches: Vec<RecordBatch>,
    max_bytes: usize,
) -> Result<Vec<EncodedSinkChunk>, io::Error> {
    let rows = batches
        .iter()
        .map(|batch| batch.num_rows() as u64)
        .sum::<u64>();
    let bytes = encode_record_batches(&batches)?;
    if bytes.len() <= max_bytes {
        return Ok(vec![EncodedSinkChunk { bytes, rows }]);
    }
    if rows <= 1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "encoded grouped sink chunk is {} bytes for {rows} row; maximum is {max_bytes}",
                bytes.len()
            ),
        ));
    }
    let take_rows = (rows as usize) / 2;
    let (head, tail) = split_batches_at_row(batches, take_rows);
    let mut out = encode_owned_batches_within_bound(head, max_bytes)?;
    out.extend(encode_owned_batches_within_bound(tail, max_bytes)?);
    Ok(out)
}

fn split_batches_at_row(
    batches: Vec<RecordBatch>,
    take_rows: usize,
) -> (Vec<RecordBatch>, Vec<RecordBatch>) {
    let mut remaining = take_rows;
    let mut head = Vec::new();
    let mut tail = Vec::new();
    for batch in batches {
        if remaining == 0 {
            tail.push(batch);
            continue;
        }
        let n = batch.num_rows();
        if n <= remaining {
            remaining -= n;
            head.push(batch);
            continue;
        }
        head.push(batch.slice(0, remaining));
        tail.push(batch.slice(remaining, n - remaining));
        remaining = 0;
    }
    (head, tail)
}

pub fn decode_record_batches(bytes: Vec<u8>) -> Result<Vec<RecordBatch>, io::Error> {
    let reader = StreamReader::try_new(Cursor::new(bytes), None)
        .map_err(|err| io::Error::other(err.to_string()))?;
    reader
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| io::Error::other(err.to_string()))
}

pub fn decode_record_batch_stream(bytes: Vec<u8>) -> Result<SendableRecordBatchStream, io::Error> {
    decode_record_batch_stream_with_stats(bytes).map(|decoded| decoded.stream)
}

pub fn record_batches_to_stream(
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
) -> SendableRecordBatchStream {
    Box::pin(VecRecordBatchStream::new(schema, batches))
}

pub fn decode_record_batch_stream_with_stats(
    bytes: Vec<u8>,
) -> Result<DecodedRecordBatchStream, io::Error> {
    let batches = decode_record_batches(bytes)?;
    let schema = batches
        .first()
        .map(|batch| batch.schema())
        .unwrap_or_else(|| Arc::new(arrow_schema::Schema::empty()));
    let rows = batches.iter().fold(0u64, |rows, batch| {
        rows.saturating_add(batch.num_rows() as u64)
    });
    Ok(DecodedRecordBatchStream {
        stream: Box::pin(VecRecordBatchStream::new(schema, batches)),
        rows,
    })
}

struct VecRecordBatchStream {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    idx: usize,
}

impl VecRecordBatchStream {
    fn new(schema: SchemaRef, batches: Vec<RecordBatch>) -> Self {
        Self {
            schema,
            batches,
            idx: 0,
        }
    }
}

impl Stream for VecRecordBatchStream {
    type Item = Result<RecordBatch, DataFusionError>;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if let Some(batch) = this.batches.get(this.idx).cloned() {
            this.idx += 1;
            Poll::Ready(Some(Ok(batch)))
        } else {
            Poll::Ready(None)
        }
    }
}

impl RecordBatchStream for VecRecordBatchStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};

    #[tokio::test]
    async fn arrow_stream_roundtrips_through_runtime_sdk() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["alice", "bob"])),
            ],
        )
        .unwrap();

        let stream: SendableRecordBatchStream =
            Box::pin(VecRecordBatchStream::new(schema, vec![batch.clone()]));

        let bytes = encode_record_batch_stream(stream).await.unwrap();
        let mut decoded = decode_record_batch_stream(bytes).unwrap();
        let decoded_batch = decoded.next().await.unwrap().unwrap();

        assert_eq!(decoded_batch.num_rows(), batch.num_rows());
        assert_eq!(decoded_batch.num_columns(), batch.num_columns());
        assert_eq!(decoded_batch.schema(), batch.schema());
    }

    #[tokio::test]
    async fn encoded_stream_reports_total_rows() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch_one = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let batch_two =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![4]))])
                .unwrap();

        let stream: SendableRecordBatchStream = Box::pin(VecRecordBatchStream::new(
            schema,
            vec![batch_one, batch_two],
        ));

        let encoded = encode_record_batch_stream_with_stats(stream).await.unwrap();

        assert_eq!(encoded.rows, 4);
        assert!(!encoded.bytes.is_empty());
    }

    #[tokio::test]
    async fn decoded_stream_reports_total_rows() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let bytes = encode_record_batches(&[batch]).unwrap();

        let decoded = decode_record_batch_stream_with_stats(bytes).unwrap();

        assert_eq!(decoded.rows, 3);
    }

    #[test]
    fn encode_within_bound_keeps_a_fitting_batch() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3, 4]))])
                .unwrap();
        let full = encode_record_batches(&[batch.clone()]).unwrap();
        let pieces = encode_record_batches_within_bound(&[batch], full.len()).unwrap();
        assert_eq!(pieces.len(), 1);
        assert_eq!(pieces[0].rows, 4);
        assert_eq!(pieces[0].bytes, full);
    }

    #[test]
    fn encode_within_bound_slices_an_oversized_batch() {
        let schema = Arc::new(Schema::new(vec![Field::new("blob", DataType::Utf8, false)]));
        let payload = "x".repeat(4096);
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(
                (0..8).map(|_| payload.clone()).collect::<Vec<_>>(),
            ))],
        )
        .unwrap();
        let full = encode_record_batches(&[batch.clone()]).unwrap();
        let one = encode_record_batches(&[batch.slice(0, 1)]).unwrap();
        let bound = one.len() + (full.len().saturating_sub(one.len()) / 2);
        assert!(
            bound >= one.len() && bound < full.len(),
            "bound {bound} one {} full {}",
            one.len(),
            full.len()
        );
        let pieces = encode_record_batches_within_bound(&[batch], bound).unwrap();
        assert!(pieces.len() >= 2, "expected split, got {}", pieces.len());
        let mut rows = 0u64;
        for piece in &pieces {
            assert!(
                piece.bytes.len() <= bound,
                "piece {} bytes exceeds bound {bound}",
                piece.bytes.len()
            );
            let decoded = decode_record_batches(piece.bytes.clone()).unwrap();
            let decoded_rows = decoded
                .iter()
                .map(|batch| batch.num_rows() as u64)
                .sum::<u64>();
            assert_eq!(decoded_rows, piece.rows);
            rows = rows.saturating_add(piece.rows);
        }
        assert_eq!(rows, 8);
    }

    #[test]
    fn encode_within_bound_rejects_a_single_row_over_the_cap() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
        let err = encode_record_batches_within_bound(&[batch], 1).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("maximum is 1"));
    }
}
