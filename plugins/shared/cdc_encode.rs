use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll as TaskPoll};

use arrow::array::{BinaryArray, Int32Array, Int64Array, RecordBatch};
use arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::error::DataFusionError;
use datafusion::physical_plan::RecordBatchStream;
use datafusion::physical_plan::SendableRecordBatchStream;
use futures::Stream;

use mfd_runtime_sdk::plugins::cdc::{SyncContext, WalPartMeta};

/// Augment a RecordBatch stream with CDC metadata columns.
/// Returns a new stream that adds mutation, order token, and tie columns
/// for every change. Does not call collapse.
pub fn augment_cdc_stream(
    stream: SendableRecordBatchStream,
    ctx: &SyncContext,
) -> SendableRecordBatchStream {
    augment_stream_with_cdc_columns(stream, &ctx.part_meta, &ctx.ties)
}

pub fn augment_stream_with_cdc_columns(
    stream: SendableRecordBatchStream,
    part_meta: &WalPartMeta,
    ties: &[(u64, u32, u64)],
) -> SendableRecordBatchStream {
    let orig_schema = stream.schema();
    let augmented_schema = build_augmented_schema(&orig_schema);
    Box::pin(CdcEncodeStream {
        inner: stream,
        schema: augmented_schema,
        rows: part_meta.rows.clone(),
        ties: ties.to_vec(),
        row_offset: 0,
    })
}

fn build_augmented_schema(original: &SchemaRef) -> SchemaRef {
    let mut fields: Vec<Arc<Field>> = original.fields().iter().cloned().collect();
    fields.extend(mfd_cdc::p5_fields().into_iter().map(Arc::new));
    Arc::new(Schema::new(fields))
}

struct CdcEncodeStream {
    inner: SendableRecordBatchStream,
    schema: SchemaRef,
    rows: Vec<mfd_runtime_sdk::plugins::cdc::WalRowMeta>,
    ties: Vec<(u64, u32, u64)>,
    row_offset: usize,
}

impl Stream for CdcEncodeStream {
    type Item = Result<RecordBatch, DataFusionError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> TaskPoll<Option<Self::Item>> {
        let this = unsafe { self.get_unchecked_mut() };
        match Pin::new(&mut this.inner).poll_next(cx) {
            TaskPoll::Ready(Some(Ok(batch))) => {
                let num_rows = batch.num_rows();
                let start = this.row_offset;
                let end = start + num_rows;

                if end > this.rows.len() {
                    return TaskPoll::Ready(Some(Err(DataFusionError::Internal(format!(
                        "CDC row metadata has {} entries but stream reached row offset {}",
                        this.rows.len(),
                        end,
                    )))));
                }

                let slice = &this.rows[start..end];
                this.row_offset = end;

                let mutations: Int32Array = slice
                    .iter()
                    .map(|r| Some(r.mutation.to_arrow_i32()))
                    .collect();

                if end > this.ties.len() {
                    return TaskPoll::Ready(Some(Err(DataFusionError::Internal(format!(
                        "CDC ties have {} entries but stream reached row offset {}",
                        this.ties.len(),
                        end,
                    )))));
                }
                let order_tokens: BinaryArray =
                    BinaryArray::from_iter_values(slice.iter().map(|r| r.order_token.as_bytes()));
                let tie_slice = &this.ties[start..end];
                let mut seq = Vec::with_capacity(tie_slice.len());
                let mut ord = Vec::with_capacity(tie_slice.len());
                let mut row = Vec::with_capacity(tie_slice.len());
                for tie in tie_slice {
                    let seq_i = match mfd_cdc::p5_tie_seq(tie.0) {
                        Ok(v) => v,
                        Err(err) => {
                            return TaskPoll::Ready(Some(Err(DataFusionError::Internal(
                                err.to_string(),
                            ))))
                        }
                    };
                    let ord_i = match mfd_cdc::p5_tie_ord(tie.1) {
                        Ok(v) => v,
                        Err(err) => {
                            return TaskPoll::Ready(Some(Err(DataFusionError::Internal(
                                err.to_string(),
                            ))))
                        }
                    };
                    let row_i = match mfd_cdc::p5_tie_row(tie.2) {
                        Ok(v) => v,
                        Err(err) => {
                            return TaskPoll::Ready(Some(Err(DataFusionError::Internal(
                                err.to_string(),
                            ))))
                        }
                    };
                    seq.push(Some(seq_i));
                    ord.push(Some(ord_i));
                    row.push(Some(row_i));
                }
                let tie_seq = Int64Array::from(seq);
                let tie_ord = Int32Array::from(ord);
                let tie_row = Int64Array::from(row);

                let mut columns: Vec<Arc<dyn arrow::array::Array>> = batch.columns().to_vec();
                columns.extend(mfd_cdc::p5_sidecar_columns(
                    mutations,
                    order_tokens,
                    tie_seq,
                    tie_ord,
                    tie_row,
                ));

                match RecordBatch::try_new(this.schema.clone(), columns) {
                    Ok(augmented) => TaskPoll::Ready(Some(Ok(augmented))),
                    Err(e) => {
                        TaskPoll::Ready(Some(Err(DataFusionError::ArrowError(Box::new(e), None))))
                    }
                }
            }
            TaskPoll::Ready(Some(Err(e))) => TaskPoll::Ready(Some(Err(e))),
            TaskPoll::Ready(None) => TaskPoll::Ready(None),
            TaskPoll::Pending => TaskPoll::Pending,
        }
    }
}

impl RecordBatchStream for CdcEncodeStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{BinaryArray, Int32Array, Int64Array, StringArray as ArrowStringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use futures::StreamExt;
    use mfd_runtime_sdk::plugins::cdc::MutationKind;

    struct VecBatchStream {
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
        index: usize,
    }

    impl Stream for VecBatchStream {
        type Item = Result<RecordBatch, DataFusionError>;
        fn poll_next(
            self: Pin<&mut Self>,
            _cx: &mut TaskContext<'_>,
        ) -> TaskPoll<Option<Self::Item>> {
            let this = unsafe { self.get_unchecked_mut() };
            if this.index < this.batches.len() {
                let batch = this.batches[this.index].clone();
                this.index += 1;
                TaskPoll::Ready(Some(Ok(batch)))
            } else {
                TaskPoll::Ready(None)
            }
        }
    }

    impl RecordBatchStream for VecBatchStream {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }
    }

    fn make_test_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let ids = Int64Array::from(vec![1, 2, 3]);
        let names = ArrowStringArray::from(vec![Some("Alice"), Some("Bob"), Some("Charlie")]);
        RecordBatch::try_new(schema, vec![Arc::new(ids), Arc::new(names)]).unwrap()
    }

    fn make_test_stream(batch: RecordBatch) -> SendableRecordBatchStream {
        let schema = batch.schema();
        Box::pin(VecBatchStream {
            schema,
            batches: vec![batch],
            index: 0,
        })
    }

    fn make_test_wal_meta() -> WalPartMeta {
        WalPartMeta {
            kind: mfd_runtime_sdk::plugins::cdc::WalPartKind::Cdc,
            row_count: 3,
            rows: vec![
                mfd_runtime_sdk::plugins::cdc::WalRowMeta::new(
                    MutationKind::Insert,
                    b"ev1".to_vec(),
                    mfd_cdc::OrderToken::new(vec![0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01])
                        .unwrap(),
                ),
                mfd_runtime_sdk::plugins::cdc::WalRowMeta::new(
                    MutationKind::Update,
                    b"ev2".to_vec(),
                    mfd_cdc::OrderToken::new(vec![0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02])
                        .unwrap(),
                ),
                mfd_runtime_sdk::plugins::cdc::WalRowMeta::new(
                    MutationKind::Delete,
                    b"ev3".to_vec(),
                    mfd_cdc::OrderToken::new(vec![0xAB, 0xCD, 0xEF, 0x01, 0x23, 0x45, 0x67, 0x89])
                        .unwrap(),
                ),
            ],
        }
    }

    #[tokio::test]
    async fn test_augment_stream_adds_cdc_columns() {
        let batch = make_test_batch();
        let stream = make_test_stream(batch);

        let meta = make_test_wal_meta();
        let ties: Vec<(u64, u32, u64)> = (0..3).map(|i| (1, 0, i)).collect();
        let mut augmented = augment_stream_with_cdc_columns(stream, &meta, &ties);

        let schema = augmented.schema();
        assert_eq!(schema.fields().len(), 7);
        assert_eq!(schema.field(2).name(), mfd_cdc::CDC_MUTATION_COL);
        assert_eq!(schema.field(2).data_type(), &DataType::Int32);
        assert_eq!(schema.field(3).name(), mfd_cdc::CDC_ORDER_COL);
        assert_eq!(schema.field(3).data_type(), &DataType::Binary);
        assert_eq!(schema.field(4).name(), mfd_cdc::CDC_SEQ_COL);
        assert_eq!(schema.field(5).name(), mfd_cdc::CDC_ORD_COL);
        assert_eq!(schema.field(6).name(), mfd_cdc::CDC_ROW_COL);

        let result_batch = augmented.next().await.unwrap().unwrap();
        assert_eq!(result_batch.num_rows(), 3);
        assert_eq!(result_batch.num_columns(), 7);

        let mutations = result_batch
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(mutations.value(0), MutationKind::Insert.to_arrow_i32());
        assert_eq!(mutations.value(1), MutationKind::Update.to_arrow_i32());
        assert_eq!(mutations.value(2), MutationKind::Delete.to_arrow_i32());

        let tokens = result_batch
            .column(3)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        assert_eq!(
            tokens.value(0),
            &[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01]
        );
        assert_eq!(
            tokens.value(1),
            &[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02]
        );
        assert_eq!(
            tokens.value(2),
            &[0xAB, 0xCD, 0xEF, 0x01, 0x23, 0x45, 0x67, 0x89]
        );
    }

    #[tokio::test]
    async fn cdc_metadata_remains_aligned_across_streamed_chunks() {
        let batch = make_test_batch();
        let schema = batch.schema();
        let stream: SendableRecordBatchStream = Box::pin(VecBatchStream {
            schema,
            batches: vec![batch.slice(0, 1), batch.slice(1, 2)],
            index: 0,
        });
        let ties: Vec<(u64, u32, u64)> = (0..3).map(|i| (1, 0, i)).collect();
        let mut augmented = augment_stream_with_cdc_columns(stream, &make_test_wal_meta(), &ties);

        let first = augmented.next().await.unwrap().unwrap();
        let second = augmented.next().await.unwrap().unwrap();
        let first_tokens = first
            .column(3)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        let second_tokens = second
            .column(3)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        assert_eq!(
            first_tokens.value(0),
            &[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01]
        );
        assert_eq!(
            second_tokens.value(0),
            &[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02]
        );
        assert_eq!(
            second_tokens.value(1),
            &[0xAB, 0xCD, 0xEF, 0x01, 0x23, 0x45, 0x67, 0x89]
        );
        assert!(augmented.next().await.is_none());
    }

    #[test]
    fn test_build_augmented_schema() {
        let orig = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let augmented = build_augmented_schema(&orig);
        assert_eq!(augmented.fields().len(), 6);
        assert_eq!(augmented.field(1).name(), mfd_cdc::CDC_MUTATION_COL);
        assert_eq!(augmented.field(2).name(), mfd_cdc::CDC_ORDER_COL);
        assert_eq!(augmented.field(3).name(), mfd_cdc::CDC_SEQ_COL);
        assert_eq!(augmented.field(4).name(), mfd_cdc::CDC_ORD_COL);
        assert_eq!(augmented.field(5).name(), mfd_cdc::CDC_ROW_COL);
    }

    #[test]
    fn mutation_kind_arrow_i32_is_one_encoding() {
        assert_eq!(
            MutationKind::Snapshot.to_arrow_i32(),
            mfd_cdc::MUTATION_SNAPSHOT
        );
        assert_eq!(
            MutationKind::Insert.to_arrow_i32(),
            mfd_cdc::MUTATION_INSERT
        );
        assert_eq!(
            MutationKind::Update.to_arrow_i32(),
            mfd_cdc::MUTATION_UPDATE
        );
        assert_eq!(
            MutationKind::Delete.to_arrow_i32(),
            mfd_cdc::MUTATION_DELETE
        );
        assert_eq!(
            MutationKind::from_arrow_i32(mfd_cdc::MUTATION_DELETE).unwrap(),
            MutationKind::Delete
        );
        assert!(MutationKind::from_arrow_i32(0).is_err());
    }

    #[tokio::test]
    async fn two_changes_of_one_key_write_two_encoded_rows_with_tie() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1i64, 1])) as Arc<dyn arrow::array::Array>],
        )
        .unwrap();
        let stream = Box::pin(VecBatchStream {
            schema,
            batches: vec![batch],
            index: 0,
        }) as SendableRecordBatchStream;
        let first = mfd_runtime_sdk::plugins::cdc::WalRowMeta::new(
            MutationKind::Insert,
            b"e1".to_vec(),
            mfd_cdc::OrderToken::new(vec![1]).unwrap(),
        );
        let second = mfd_runtime_sdk::plugins::cdc::WalRowMeta::new(
            MutationKind::Update,
            b"e2".to_vec(),
            mfd_cdc::OrderToken::new(vec![1]).unwrap(),
        );
        let meta = WalPartMeta {
            kind: mfd_runtime_sdk::plugins::cdc::WalPartKind::Cdc,
            row_count: 2,
            rows: vec![first, second],
        };
        let ties = vec![(9, 2, 0), (9, 2, 1)];
        let mut augmented = augment_stream_with_cdc_columns(stream, &meta, &ties);
        let result = augmented.next().await.unwrap().unwrap();
        assert_eq!(result.num_rows(), 2);
        let seq = result
            .column_by_name(mfd_cdc::CDC_SEQ_COL)
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(seq.value(0), 9);
        assert_eq!(seq.value(1), 9);
        let ord = result
            .column_by_name(mfd_cdc::CDC_ORD_COL)
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(ord.value(0), 2);
        assert_eq!(ord.value(1), 2);
        let row = result
            .column_by_name(mfd_cdc::CDC_ROW_COL)
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(row.value(0), 0);
        assert_eq!(row.value(1), 1);
    }

    #[test]
    fn empty_order_token_is_unrepresentable() {
        assert!(mfd_cdc::OrderToken::new(vec![]).is_err());
    }
}
