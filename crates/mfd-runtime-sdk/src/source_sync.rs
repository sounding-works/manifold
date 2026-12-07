use std::collections::{HashMap, HashSet};
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::SyncSender;
use std::sync::{Arc, Condvar, Mutex as StdMutex};

use mfd_core::helpers::offsets::{OffsetKey, OffsetTypes};
use mfd_core::ingest_work::{IngestBatch, ThroughputMetrics};
use mfd_core::plugins::cdc::{CheckpointAuthority, CheckpointEnvelope, CheckpointKind};
use mfd_core::plugins::source_sync::{
    DurableBatchAck, OffsetValidationEntry, PayloadSubmissionBatch, SourcePayloadTask,
    SourceSyncContext,
};
use mfd_core::runtime_plugins::protocol::{
    HostOffsetFrame, OffsetCursor, PluginDataFrame, PluginOffsetFrame, RuntimeCheckpointUpdate,
    RuntimeExecutionMode, RuntimeIngestAck, RuntimeOffsetMaterializationHint,
    RuntimeOffsetValidationEntry, RuntimeRawIngestBatch, RuntimeSessionHello,
    RUNTIME_PROTOCOL_VERSION, SKIPPR_RUNTIME_OFFSET_ADDR_ENV, SKIPPR_RUNTIME_SESSION_TOKEN_ENV,
};
use mfd_core::runtime_plugins::wire::{read_frame, write_frame};
use tokio::net::TcpStream;
use tokio::runtime::Handle;
use tokio::sync::Mutex;

use crate::append_source_runtime::{
    block_on_handle, ControlWriter, DataWriter, RuntimeSourceActivity,
};

/// Keep host-ingest frames under the runtime wire limit (see `wire::MAX_RUNTIME_FRAME_BYTES`).
const MAX_SOURCE_PAYLOAD_FRAME_BYTES: usize = 256 * 1024 * 1024;
const SOURCE_PAYLOAD_FRAME_HEADROOM: usize = 64 * 1024;
/// JSONL payload cap so bincode wrapping stays under [`MAX_SOURCE_PAYLOAD_FRAME_BYTES`].
const MAX_SOURCE_BATCH_PAYLOAD_BYTES: usize = 192 * 1024 * 1024;

fn encoded_source_frame_len(tasks: &[Vec<RuntimeRawIngestBatch>]) -> usize {
    bincode::serialize(&PluginDataFrame::SourcePayloadBatches {
        request_id: 0,
        tasks: tasks.to_vec(),
    })
    .map(|bytes| bytes.len())
    .unwrap_or(usize::MAX)
}

fn split_raw_ingest_batch_with_limit(
    batch: RuntimeRawIngestBatch,
    limit: usize,
) -> Vec<RuntimeRawIngestBatch> {
    // Opt-in: whole-object file payloads (no CDC, no existing position).
    // Postgres LSN / OTLP already set offset_cursor and must keep auto-Closed.
    if batch.data.len() <= limit
        || batch.cdc_rows.is_some()
        || batch.offset_cursor.is_some()
        || !batch.seal
    {
        return vec![batch];
    }

    let original_key = batch.offset_key.clone();
    let source_uri = batch.source_uri.clone();
    let namespace = batch.namespace.clone();
    let data = batch.data;
    let mut pieces = Vec::new();
    let mut start = 0usize;
    while start < data.len() {
        let mut end = (start.saturating_add(limit)).min(data.len());
        if end < data.len() {
            if let Some(rel) = data[start..end].iter().rposition(|&b| b == b'\n') {
                end = start + rel + 1;
            } else if let Some(rel) = data[start..].iter().position(|&b| b == b'\n') {
                end = start + rel + 1;
            } else {
                end = data.len();
            }
            if end == start {
                end = data.len();
            }
        }
        let is_last = end >= data.len();
        let slice = data[start..end].to_vec();
        let bytes = slice.len();
        pieces.push(RuntimeRawIngestBatch {
            offset_key: original_key.clone(),
            data: slice,
            bytes,
            offset_cursor: Some(OffsetCursor::Pos(end as u64)),
            source_uri: source_uri.clone(),
            namespace: namespace.clone(),
            cdc_rows: None,
            seal: is_last,
        });
        start = end;
    }
    pieces
}

fn explode_oversized_tasks(
    runtime_tasks: Vec<Vec<RuntimeRawIngestBatch>>,
    batch_limit: usize,
) -> Vec<Vec<RuntimeRawIngestBatch>> {
    let mut out = Vec::new();
    for task in runtime_tasks {
        for batch in task {
            for piece in split_raw_ingest_batch_with_limit(batch, batch_limit) {
                out.push(vec![piece]);
            }
        }
    }
    out
}

fn chunk_source_payload_tasks(
    runtime_tasks: Vec<Vec<RuntimeRawIngestBatch>>,
) -> Vec<Vec<Vec<RuntimeRawIngestBatch>>> {
    chunk_source_payload_tasks_with_limits(
        runtime_tasks,
        MAX_SOURCE_BATCH_PAYLOAD_BYTES,
        MAX_SOURCE_PAYLOAD_FRAME_BYTES.saturating_sub(SOURCE_PAYLOAD_FRAME_HEADROOM),
    )
}

fn chunk_source_payload_tasks_with_limits(
    runtime_tasks: Vec<Vec<RuntimeRawIngestBatch>>,
    batch_limit: usize,
    frame_limit: usize,
) -> Vec<Vec<Vec<RuntimeRawIngestBatch>>> {
    let limit = frame_limit;
    let runtime_tasks = explode_oversized_tasks(runtime_tasks, batch_limit);
    let mut chunks: Vec<Vec<Vec<RuntimeRawIngestBatch>>> = Vec::new();
    let mut current: Vec<Vec<RuntimeRawIngestBatch>> = Vec::new();

    for task in runtime_tasks {
        current.push(task);
        let encoded_len = encoded_source_frame_len(&current);
        if encoded_len > limit {
            let overflow = current
                .pop()
                .expect("chunk probe always has at least one task");
            if !current.is_empty() {
                chunks.push(std::mem::take(&mut current));
            }
            current.push(overflow);
        }
    }

    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

struct IngestAckState {
    pending: HashSet<u64>,
    completed: HashMap<u64, Result<(), String>>,
}

pub(crate) struct RuntimeIngestAckClient {
    state: Arc<(StdMutex<IngestAckState>, Condvar)>,
    next_request_id: AtomicU64,
}

impl RuntimeIngestAckClient {
    pub(crate) fn new() -> Self {
        Self {
            state: Arc::new((
                StdMutex::new(IngestAckState {
                    pending: HashSet::new(),
                    completed: HashMap::new(),
                }),
                Condvar::new(),
            )),
            next_request_id: AtomicU64::new(1),
        }
    }

    fn next_request_id(&self) -> u64 {
        self.next_request_id.fetch_add(1, Ordering::Relaxed)
    }

    fn register_request(&self, request_id: u64) {
        let (lock, cv) = &*self.state;
        let mut guard = lock.lock().unwrap();
        guard.pending.insert(request_id);
        cv.notify_all();
    }

    pub(crate) fn resolve_ack(&self, ack: RuntimeIngestAck) {
        let (lock, cv) = &*self.state;
        let mut guard = lock.lock().unwrap();
        guard.pending.remove(&ack.request_id);
        let result = ack.error.map_or(Ok(()), Err);
        guard.completed.insert(ack.request_id, result);
        cv.notify_all();
    }

    pub(crate) fn fail_all(&self, message: String) {
        let (lock, cv) = &*self.state;
        let mut guard = lock.lock().unwrap();
        let pending = std::mem::take(&mut guard.pending);
        for request_id in pending {
            guard.completed.insert(request_id, Err(message.clone()));
        }
        cv.notify_all();
    }

    fn wait_for_request_ids(&self, request_ids: &[u64]) -> Result<(), io::Error> {
        let mut remaining: HashSet<u64> = request_ids.iter().copied().collect();
        let (lock, cv) = &*self.state;
        let mut guard = lock.lock().unwrap();
        while !remaining.is_empty() {
            let completed_ids = remaining
                .iter()
                .copied()
                .filter(|request_id| guard.completed.contains_key(request_id))
                .collect::<Vec<_>>();
            for request_id in completed_ids {
                remaining.remove(&request_id);
                match guard.completed.remove(&request_id).unwrap() {
                    Ok(()) => {}
                    Err(err) => return Err(io::Error::other(err)),
                }
            }
            if !remaining.is_empty() {
                guard = cv.wait(guard).unwrap();
            }
        }
        Ok(())
    }

    fn drain(&self) -> Result<(), io::Error> {
        let (lock, cv) = &*self.state;
        let mut guard = lock.lock().unwrap();
        while !guard.pending.is_empty() {
            guard = cv.wait(guard).unwrap();
        }
        let completed = std::mem::take(&mut guard.completed);
        for (_, result) in completed {
            result.map_err(io::Error::other)?;
        }
        Ok(())
    }
}

enum OffsetServiceResponse {
    Validate(Vec<bool>),
    LoadCheckpoint(Option<CheckpointEnvelope>),
}

pub(crate) struct RuntimeOffsetClient {
    handle: Handle,
    writer: Arc<Mutex<tokio::net::tcp::OwnedWriteHalf>>,
    pending: Arc<StdMutex<HashMap<u64, SyncSender<Result<OffsetServiceResponse, String>>>>>,
    next_request_id: AtomicU64,
}

impl RuntimeOffsetClient {
    async fn connect() -> io::Result<(Self, tokio::net::tcp::OwnedReadHalf)> {
        let addr = std::env::var(SKIPPR_RUNTIME_OFFSET_ADDR_ENV).map_err(|_| {
            io::Error::other(format!(
                "missing {} for runtime source",
                SKIPPR_RUNTIME_OFFSET_ADDR_ENV
            ))
        })?;
        let token = std::env::var(SKIPPR_RUNTIME_SESSION_TOKEN_ENV).map_err(|_| {
            io::Error::other(format!(
                "missing {} for runtime source",
                SKIPPR_RUNTIME_SESSION_TOKEN_ENV
            ))
        })?;
        let mut stream = TcpStream::connect(addr).await?;
        let hello = RuntimeSessionHello {
            protocol_version: RUNTIME_PROTOCOL_VERSION,
            token,
        };
        write_frame(&mut stream, &hello).await?;
        let (reader, writer) = stream.into_split();
        let client = Self {
            handle: Handle::current(),
            writer: Arc::new(Mutex::new(writer)),
            pending: Arc::new(StdMutex::new(HashMap::new())),
            next_request_id: AtomicU64::new(1),
        };
        Ok((client, reader))
    }

    fn register_request(
        &self,
        request_id: u64,
        tx: SyncSender<Result<OffsetServiceResponse, String>>,
    ) {
        self.pending.lock().unwrap().insert(request_id, tx);
    }

    fn resolve_response(&self, response: HostOffsetFrame) {
        let (request_id, payload) = match response {
            HostOffsetFrame::ValidateOffsetBatchResponse {
                request_id,
                should_process,
            } => (request_id, OffsetServiceResponse::Validate(should_process)),
            HostOffsetFrame::LoadCheckpointResponse {
                request_id,
                envelope,
            } => (request_id, OffsetServiceResponse::LoadCheckpoint(envelope)),
        };
        if let Some(tx) = self.pending.lock().unwrap().remove(&request_id) {
            let _ = tx.send(Ok(payload));
        }
    }

    async fn send_validate_batch(
        &self,
        entries: Vec<RuntimeOffsetValidationEntry>,
    ) -> io::Result<Vec<bool>> {
        let request_id = self.next_request_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        self.register_request(request_id, tx);
        let frame = PluginOffsetFrame::ValidateOffsetBatch {
            request_id,
            entries,
        };
        {
            let mut guard = self.writer.lock().await;
            write_frame(&mut *guard, &frame).await?;
        }
        let response = rx
            .recv()
            .map_err(|err| io::Error::other(format!("offset service response dropped: {err}")))?
            .map_err(io::Error::other)?;
        match response {
            OffsetServiceResponse::Validate(should_process) => Ok(should_process),
            OffsetServiceResponse::LoadCheckpoint(_) => Err(io::Error::other(
                "offset service returned checkpoint response for validate request",
            )),
        }
    }

    async fn send_load_checkpoint(&self, key: String) -> io::Result<Option<CheckpointEnvelope>> {
        let request_id = self.next_request_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        self.register_request(request_id, tx);
        let frame = PluginOffsetFrame::LoadCheckpoint { request_id, key };
        {
            let mut guard = self.writer.lock().await;
            write_frame(&mut *guard, &frame).await?;
        }
        let response = rx
            .recv()
            .map_err(|err| io::Error::other(format!("offset service response dropped: {err}")))?
            .map_err(io::Error::other)?;
        match response {
            OffsetServiceResponse::LoadCheckpoint(envelope) => Ok(envelope),
            OffsetServiceResponse::Validate(_) => Err(io::Error::other(
                "offset service returned validate response for checkpoint request",
            )),
        }
    }
}

pub(crate) async fn run_offset_service_reader_loop(
    mut reader: tokio::net::tcp::OwnedReadHalf,
    client: Arc<RuntimeOffsetClient>,
) -> io::Result<()> {
    loop {
        let frame: HostOffsetFrame = match read_frame(&mut reader).await {
            Ok(frame) => frame,
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(err) => return Err(err),
        };
        client.resolve_response(frame);
    }
}

pub struct RuntimeSourceSyncContext {
    control_writer: ControlWriter,
    data_writer: DataWriter,
    offset_client: Arc<RuntimeOffsetClient>,
    ingest_ack_client: Arc<RuntimeIngestAckClient>,
    suppress_payloads: bool,
    metrics: Arc<StdMutex<ThroughputMetrics>>,
    activity: RuntimeSourceActivity,
    execution_mode: RuntimeExecutionMode,
}

impl RuntimeSourceSyncContext {
    pub(crate) async fn new(
        control_writer: ControlWriter,
        data_writer: DataWriter,
        ingest_ack_client: Arc<RuntimeIngestAckClient>,
        suppress_payloads: bool,
        activity: RuntimeSourceActivity,
        execution_mode: RuntimeExecutionMode,
    ) -> io::Result<(Self, tokio::net::tcp::OwnedReadHalf)> {
        let (offset_client, offset_reader) = RuntimeOffsetClient::connect().await?;
        let offset_client = Arc::new(offset_client);
        Ok((
            Self {
                control_writer,
                data_writer,
                offset_client,
                ingest_ack_client,
                suppress_payloads,
                metrics: Arc::new(StdMutex::new(ThroughputMetrics {
                    bytes_per_second: 0,
                    active_cores: 0,
                    queue_length: 0,
                    optimal_chunk_size: 0,
                })),
                activity,
                execution_mode,
            },
            offset_reader,
        ))
    }

    fn note_source_data(&self, bytes: usize) {
        if bytes > 0 {
            self.activity.mark_source_data();
        }
    }

    pub(crate) fn offset_client(&self) -> Arc<RuntimeOffsetClient> {
        self.offset_client.clone()
    }

    pub fn last_metrics(&self) -> ThroughputMetrics {
        self.metrics.lock().unwrap().clone()
    }
}

impl SourceSyncContext for RuntimeSourceSyncContext {
    fn execution_mode(&self) -> RuntimeExecutionMode {
        self.execution_mode
    }

    fn submit_payload_tasks(
        &self,
        tasks: Vec<SourcePayloadTask>,
    ) -> Result<ThroughputMetrics, io::Error> {
        self.submit_payload_tasks_accepted(tasks)
            .map(|submission| submission.metrics)
    }

    fn submit_payload_tasks_accepted(
        &self,
        tasks: Vec<SourcePayloadTask>,
    ) -> Result<PayloadSubmissionBatch, io::Error> {
        if self.suppress_payloads || tasks.is_empty() {
            return Ok(PayloadSubmissionBatch::already_durable(self.last_metrics()));
        }

        let runtime_tasks = tasks
            .into_iter()
            .map(|task| {
                task.batches
                    .into_iter()
                    .map(|batch| RuntimeRawIngestBatch {
                        offset_key: batch.offset_key,
                        data: batch.data,
                        bytes: batch.bytes,
                        offset_cursor: batch.offset_pos.map(OffsetCursor::Pos),
                        source_uri: batch.source_uri,
                        namespace: batch.namespace,
                        cdc_rows: batch.cdc_rows,
                        seal: batch.seal,
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();

        let mut request_ids = Vec::new();
        let total_bytes = runtime_tasks
            .iter()
            .flat_map(|task| task.iter())
            .map(|batch| batch.bytes)
            .sum::<usize>();

        for (chunk_idx, chunk) in chunk_source_payload_tasks(runtime_tasks)
            .into_iter()
            .enumerate()
        {
            if chunk_idx > 0 && !request_ids.is_empty() {
                self.ingest_ack_client.wait_for_request_ids(&request_ids)?;
                request_ids.clear();
            }
            let request_id = self.ingest_ack_client.next_request_id();
            self.ingest_ack_client.register_request(request_id);
            if let Err(err) = block_on_handle(&self.control_writer.handle, async {
                self.data_writer
                    .write(&PluginDataFrame::SourcePayloadBatches {
                        request_id,
                        tasks: chunk,
                    })
                    .await
            }) {
                self.ingest_ack_client.resolve_ack(RuntimeIngestAck {
                    request_id,
                    error: Some(format!("failed to submit runtime ingest payload: {err}")),
                });
                return Err(err);
            }
            request_ids.push(request_id);
        }

        self.note_source_data(total_bytes);
        Ok(PayloadSubmissionBatch {
            request_ids,
            bytes: total_bytes,
            metrics: self.last_metrics(),
        })
    }

    fn wait_payload_acks(&self, submissions: &[PayloadSubmissionBatch]) -> Result<(), io::Error> {
        let request_ids = submissions
            .iter()
            .flat_map(|submission| submission.request_ids.iter().copied())
            .collect::<Vec<_>>();
        self.ingest_ack_client.wait_for_request_ids(&request_ids)
    }

    fn drain_payload_acks(&self) -> Result<(), io::Error> {
        self.ingest_ack_client.drain()
    }

    fn validate_offset_batch(
        &self,
        entries: &[OffsetValidationEntry],
    ) -> Result<Vec<bool>, io::Error> {
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let payload = entries
            .iter()
            .map(|entry| RuntimeOffsetValidationEntry {
                key: entry.key.clone(),
                offset_type: entry.offset_type,
                offset_value: entry.offset_value,
            })
            .collect();
        block_on_handle(&self.offset_client.handle, async {
            self.offset_client.send_validate_batch(payload).await
        })
    }

    fn relay_offset_hints(
        &self,
        hints: Vec<RuntimeOffsetMaterializationHint>,
    ) -> Result<(), io::Error> {
        if self.suppress_payloads || hints.is_empty() {
            return Ok(());
        }
        block_on_handle(&self.control_writer.handle, async {
            self.data_writer
                .write(&PluginDataFrame::OffsetMaterializationHints { hints })
                .await
        })
    }

    fn store_checkpoint(&self, key: &str, envelope: &CheckpointEnvelope) -> Result<(), String> {
        if self.suppress_payloads {
            return Ok(());
        }
        block_on_handle(&self.control_writer.handle, async {
            self.data_writer
                .write(&PluginDataFrame::CheckpointUpdate {
                    update: RuntimeCheckpointUpdate {
                        key: key.to_string(),
                        envelope: envelope.clone(),
                    },
                })
                .await
                .map_err(|err| err.to_string())
        })
    }

    fn load_checkpoint_envelope(&self, key: &str) -> Result<Option<CheckpointEnvelope>, String> {
        block_on_handle(&self.offset_client.handle, async {
            self.offset_client
                .send_load_checkpoint(key.to_string())
                .await
        })
        .map_err(|err| err.to_string())
    }
}

fn empty_metrics() -> ThroughputMetrics {
    ThroughputMetrics {
        bytes_per_second: 0,
        active_cores: 0,
        queue_length: 0,
        optimal_chunk_size: 0,
    }
}

/// Submit one schedulable batch group. Returns after the host accepts the frame,
/// not after WAL persist. Use [`submit_payload_batches_durable`] before origin
/// ack, delete, commit, or checkpoint.
pub fn submit_payload_batches(
    ctx: &dyn SourceSyncContext,
    batches: Vec<IngestBatch>,
) -> Result<ThroughputMetrics, io::Error> {
    if batches.is_empty() {
        return Ok(empty_metrics());
    }
    ctx.submit_payload_tasks_accepted(vec![source_payload_task(batches)])
        .map(|submission| submission.metrics)
}

/// Submit and wait until WAL persist ACK. Required before committing Kafka
/// offsets, AMQP/SQS deletes, or source checkpoints. Discover schema ACK
/// returns `origin_commit_permitted == false`.
pub fn submit_payload_batches_durable(
    ctx: &dyn SourceSyncContext,
    batches: Vec<IngestBatch>,
) -> Result<DurableBatchAck, io::Error> {
    if batches.is_empty() {
        return Ok(DurableBatchAck::from_sync_context(ctx, empty_metrics()));
    }
    let metrics = ctx.submit_payload_tasks_and_wait(vec![source_payload_task(batches)])?;
    Ok(DurableBatchAck::from_sync_context(ctx, metrics))
}

/// Submit multiple schedulable batch groups. Returns after host accept, not persist.
pub fn submit_payload_batch_groups(
    ctx: &dyn SourceSyncContext,
    groups: Vec<Vec<IngestBatch>>,
) -> Result<ThroughputMetrics, io::Error> {
    if groups.is_empty() {
        return Ok(empty_metrics());
    }
    let tasks = groups
        .into_iter()
        .map(source_payload_task)
        .collect::<Vec<_>>();
    ctx.submit_payload_tasks_accepted(tasks)
        .map(|submission| submission.metrics)
}

/// Submit groups and wait until WAL persist ACK.
pub fn submit_payload_batch_groups_durable(
    ctx: &dyn SourceSyncContext,
    groups: Vec<Vec<IngestBatch>>,
) -> Result<DurableBatchAck, io::Error> {
    if groups.is_empty() {
        return Ok(DurableBatchAck::from_sync_context(ctx, empty_metrics()));
    }
    let tasks = groups
        .into_iter()
        .map(source_payload_task)
        .collect::<Vec<_>>();
    let metrics = ctx.submit_payload_tasks_and_wait(tasks)?;
    Ok(DurableBatchAck::from_sync_context(ctx, metrics))
}

/// Returns true when a Closed partition was already ingested and should be skipped.
///
/// Offset-service I/O fails the call (`Err`); callers must not ingest as unseen.
pub fn partition_already_closed(
    ctx: &dyn SourceSyncContext,
    key: &OffsetKey,
) -> Result<bool, io::Error> {
    Ok(!validate_offset_key(ctx, key, OffsetTypes::Closed, 1)?)
}

/// Keep list-page keys whose Closed offset is unset. GET starts on the first
/// non-Closed key in page order.
pub fn collect_open_list_keys(
    items: Vec<(String, i64)>,
    should_process: Vec<bool>,
) -> Vec<(String, i64)> {
    items
        .into_iter()
        .zip(should_process)
        .filter_map(|(item, process)| process.then_some(item))
        .collect()
}

/// Validate a single offset key through the batched offset service.
///
/// For Closed offsets this returns whether the partition should still be processed.
pub fn validate_offset_key(
    ctx: &dyn SourceSyncContext,
    key: &OffsetKey,
    offset_type: OffsetTypes,
    offset_value: u64,
) -> Result<bool, io::Error> {
    let entry = offset_validation_entry(
        key.namespace.clone(),
        key.partition.clone(),
        offset_type,
        offset_value,
    );
    let mut results = ctx.validate_offset_batch(&[entry])?;
    results
        .pop()
        .ok_or_else(|| io::Error::other("offset service returned no result"))
}

pub const CHECKPOINT_PAYLOAD_VERSION: u32 = 1;

/// Load a typed checkpoint payload from the host offset store.
pub fn load_checkpoint_payload<T: serde::de::DeserializeOwned>(
    ctx: &dyn SourceSyncContext,
    key: &str,
) -> Result<Option<T>, io::Error> {
    match ctx
        .load_checkpoint_envelope(key)
        .map_err(io::Error::other)?
    {
        None => Ok(None),
        Some(envelope) => envelope
            .into_payload()
            .map(Some)
            .map_err(|err| io::Error::other(err.to_string())),
    }
}

/// Persist a typed checkpoint payload to the host offset store.
pub fn store_checkpoint_payload<T: serde::Serialize>(
    ctx: &dyn SourceSyncContext,
    key: &str,
    payload: &T,
) -> io::Result<()> {
    let envelope = CheckpointEnvelope::from_payload(
        CheckpointAuthority::AdvisoryHint,
        CheckpointKind::SourceResume,
        CHECKPOINT_PAYLOAD_VERSION,
        payload,
    )
    .map_err(|e| io::Error::other(e.to_string()))?;
    ctx.store_checkpoint(key, &envelope)
        .map_err(io::Error::other)
}

pub fn offset_validation_entry(
    namespace: impl Into<String>,
    partition: impl Into<String>,
    offset_type: OffsetTypes,
    offset_value: u64,
) -> OffsetValidationEntry {
    OffsetValidationEntry {
        key: mfd_core::helpers::offsets::OffsetKey::new(namespace, partition),
        offset_type,
        offset_value,
    }
}

pub fn source_payload_task(batches: Vec<IngestBatch>) -> SourcePayloadTask {
    SourcePayloadTask { batches }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_ack_client() -> RuntimeIngestAckClient {
        RuntimeIngestAckClient::new()
    }

    #[test]
    fn ingest_ack_client_propagates_nack() {
        let client = test_ack_client();
        client.register_request(7);

        client.resolve_ack(RuntimeIngestAck {
            request_id: 7,
            error: Some("wal failed".to_string()),
        });

        let err = client.wait_for_request_ids(&[7]).unwrap_err();
        assert!(err.to_string().contains("wal failed"));
    }

    #[test]
    fn ingest_ack_client_drains_successful_completions() {
        let client = test_ack_client();
        client.register_request(8);
        client.resolve_ack(RuntimeIngestAck {
            request_id: 8,
            error: None,
        });

        client.drain().unwrap();
    }

    #[test]
    fn ingest_ack_client_fail_all_completes_pending_requests() {
        let client = test_ack_client();
        client.register_request(9);
        client.register_request(10);

        client.fail_all("host stopped".to_string());

        let err = client.wait_for_request_ids(&[9, 10]).unwrap_err();
        assert!(err.to_string().contains("host stopped"));
    }

    #[test]
    fn wait_payload_acks_still_require_persist_ack() {
        use std::sync::Arc;
        use std::time::Duration;

        let client = Arc::new(test_ack_client());
        client.register_request(4);

        let waiter = Arc::clone(&client);
        let handle = std::thread::spawn(move || waiter.wait_for_request_ids(&[4]));
        std::thread::sleep(Duration::from_millis(40));
        assert!(
            !handle.is_finished(),
            "persist wait must not complete before ACK"
        );
        client.resolve_ack(RuntimeIngestAck {
            request_id: 4,
            error: None,
        });
        handle.join().unwrap().unwrap();
        client.drain().unwrap();
    }

    struct ClosedCheckCtx {
        batch: Result<Vec<bool>, io::ErrorKind>,
    }

    impl SourceSyncContext for ClosedCheckCtx {
        fn execution_mode(&self) -> RuntimeExecutionMode {
            RuntimeExecutionMode::Sync
        }

        fn submit_payload_tasks(
            &self,
            _tasks: Vec<SourcePayloadTask>,
        ) -> Result<ThroughputMetrics, io::Error> {
            Err(io::Error::other("unused"))
        }

        fn validate_offset_batch(
            &self,
            _entries: &[OffsetValidationEntry],
        ) -> Result<Vec<bool>, io::Error> {
            self.batch
                .clone()
                .map_err(|kind| io::Error::new(kind, "offset store down"))
        }

        fn relay_offset_hints(
            &self,
            _hints: Vec<RuntimeOffsetMaterializationHint>,
        ) -> Result<(), io::Error> {
            Ok(())
        }

        fn store_checkpoint(
            &self,
            _key: &str,
            _envelope: &CheckpointEnvelope,
        ) -> Result<(), String> {
            Ok(())
        }

        fn load_checkpoint_envelope(
            &self,
            _key: &str,
        ) -> Result<Option<CheckpointEnvelope>, String> {
            Ok(None)
        }
    }

    #[test]
    fn collect_open_list_keys_skips_closed_and_gets_first_open() {
        let page = vec![
            ("closed/a".into(), 10),
            ("open/b".into(), 20),
            ("closed/c".into(), 30),
            ("open/d".into(), 40),
        ];
        let get = collect_open_list_keys(page, vec![false, true, false, true]);
        assert_eq!(get, vec![("open/b".into(), 20), ("open/d".into(), 40)]);
        assert_eq!(get[0].0, "open/b");
    }

    #[test]
    fn closed_check_fails_closed_on_offset_service_error() {
        let key = OffsetKey::new("ns", "part");
        let missing = ClosedCheckCtx {
            batch: Ok(vec![true]),
        };
        assert!(!partition_already_closed(&missing, &key).unwrap());
        let closed = ClosedCheckCtx {
            batch: Ok(vec![false]),
        };
        assert!(partition_already_closed(&closed, &key).unwrap());
        let down = ClosedCheckCtx {
            batch: Err(io::ErrorKind::Other),
        };
        assert!(partition_already_closed(&down, &key).is_err());
    }

    fn raw_jsonl_batch(partition: &str, body: &str) -> RuntimeRawIngestBatch {
        let data = body.as_bytes().to_vec();
        let bytes = data.len();
        RuntimeRawIngestBatch {
            offset_key: mfd_core::helpers::offsets::OffsetKey::new("bucket", partition),
            data,
            bytes,
            offset_cursor: None,
            source_uri: format!("s3://bucket/{partition}"),
            namespace: None,
            cdc_rows: None,
            seal: true,
        }
    }

    #[test]
    fn split_jsonl_batch_keeps_one_offset_key_and_seals_last() {
        let batch = raw_jsonl_batch("obj.jsonl", "{\"a\":1}\n{\"b\":2}\n{\"c\":3}\n");
        let pieces = split_raw_ingest_batch_with_limit(batch, 10);
        assert!(pieces.len() >= 2, "pieces={}", pieces.len());
        let last = pieces.last().unwrap();
        assert_eq!(last.offset_key.partition, "obj.jsonl");
        assert!(last.seal);
        let mut prev_end = 0u64;
        for piece in &pieces[..pieces.len() - 1] {
            assert_eq!(piece.offset_key.partition, "obj.jsonl");
            assert!(!piece.seal);
            let end = piece
                .offset_cursor
                .as_ref()
                .and_then(|c| c.as_pos())
                .expect("chunk stamps exclusive end");
            assert!(end > prev_end);
            prev_end = end;
        }
        assert_eq!(
            last.offset_cursor.as_ref().and_then(|c| c.as_pos()),
            Some(b"{\"a\":1}\n{\"b\":2}\n{\"c\":3}\n".len() as u64)
        );
        let joined: Vec<u8> = pieces.iter().flat_map(|p| p.data.iter().copied()).collect();
        assert_eq!(joined, b"{\"a\":1}\n{\"b\":2}\n{\"c\":3}\n");
    }

    #[test]
    fn split_skips_cdc_and_positioned_batches() {
        let mut cdc = raw_jsonl_batch("obj.jsonl", "{\"a\":1}\n{\"b\":2}\n{\"c\":3}\n");
        cdc.cdc_rows = Some(Vec::new());
        assert_eq!(split_raw_ingest_batch_with_limit(cdc, 10).len(), 1);
        let mut positioned = raw_jsonl_batch("obj.jsonl", "{\"a\":1}\n{\"b\":2}\n{\"c\":3}\n");
        positioned.offset_cursor = Some(OffsetCursor::Pos(9));
        assert_eq!(split_raw_ingest_batch_with_limit(positioned, 10).len(), 1);
    }

    #[test]
    fn explode_then_chunk_keeps_each_frame_under_wire_limit() {
        let mut body = String::new();
        for i in 0..80 {
            body.push_str(&format!("{{\"n\":{i},\"pad\":\"xxxxxxxx\"}}\n"));
        }
        let batch = raw_jsonl_batch("big.jsonl", &body);
        let batch_limit = 64;
        let frame_limit = 4096;
        let chunks =
            chunk_source_payload_tasks_with_limits(vec![vec![batch]], batch_limit, frame_limit);
        assert!(
            chunks.len() >= 2,
            "expected split frames, got {}",
            chunks.len()
        );
        for chunk in &chunks {
            assert!(
                encoded_source_frame_len(chunk) <= frame_limit,
                "frame encoded {} over {}",
                encoded_source_frame_len(chunk),
                frame_limit
            );
        }
        let last_partition = chunks
            .last()
            .and_then(|c| c.last())
            .and_then(|t| t.last())
            .map(|b| b.offset_key.partition.as_str());
        assert_eq!(last_partition, Some("big.jsonl"));
    }
}
