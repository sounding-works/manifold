# RFC 0001: Distributed WAL ingestion and compaction

- **Status:** Implemented
- **Date:** 2026-12-05
- **Scope:** every live WAL × Manifold Store backend on `main` (not a new SKU with a second catalog)
- **Amends:** [Manifold Store KV](../docs/maintainers/manifold-store-kv.md) — catalog-before-ACK and “query pin is Store-fresh” only. Single-writer Store, no remote Store, no `leases` family, no clustered WAL stay.
- **Does not implement** clustered WAL / exclusive ingest-writer fencing (`poc/clustered-ha`)

## 1. Summary

Decouple plugin ACK from Manifold Store commit on **all** current WAL and Store backends.

- ACK = durable WAL **payload** (`PayloadLocation::Disk` or `PayloadLocation::S3`)
- Manifold Store catalog commit is async best-effort and may trail
- Query / STREAM / compaction read the Store pin, not a strongly consistent read-after-write against ingest
- Recovery rebuilds the **catalog** family from a WAL payload scan
- Compaction stays strip-read + fenced single publisher per slice into Iceberg

The trailing index **is** Manifold Store (`ManifoldStore` / `ManifoldStoreRead`: **memory** and **fjall**). It is not a second KV (not SlateDB-as-product). A future Store impl (including SlateDB) MUST pass the same conformance suite and MUST NOT fork catalog/offset/schema families.

WAL payload bytes remain `.seg` on disk or S3 objects. That does not change.

## 2. Motivation

Today on `main`:

1. `SourcePayloadBatches` ACK waits for WAL persist that includes a catalog / Store commit (`PutCond::SeqAdvance`, offsets on `SegmentRow`).
2. `mfd query` pins Iceberg ∪ WAL from Manifold Store (`read_boundary`). That pin assumes the Store-visible WAL set is complete and has no duplicate logical ingest rows.
3. Schema evolution is serialized in-process (slow-ingest worker + per-namespace mutex), then `publish_evolved_namespace` (Store → `METADATA` → dest Arrow).
4. Compaction strip-reads WAL slices (`SliceBitmap`) on the writer host. `CatalogFence` is local (`NodeId::single_node`).
5. [Manifold Store KV](../docs/maintainers/manifold-store-kv.md) forbids remote Store, multi-writer, and sharding.

This RFC is a hard cutover of the ACK/visibility contract on every live backend pair. It is not a dual ingest API and not S3-only.

## 3. Locked contracts

These are locked. Implementation must not re-open them.

| # | Lock |
|---|---|
| L1 | **ACK = durable WAL payload** at the L2 identity key. Disk: today’s `write_payload_atomically` (tmp + `sync_data` + rename + `fsync_dir`). S3: complete object (`put_or_reconcile`; ignore incomplete MPU). Store (`flushing_commit`) and Iceberg are not on the ACK path. |
| L2 | **Same in-flight session `request_id` → one `SegmentId` → one object.** `SegmentId` is `{session_token}-{request_id}` (UUID + decimal; both pass `validate_path_component`). Pipeline is already in the disk root / S3 prefix — do not hash `PipelineKey` into the id. No wall-clock. No `random_str(16)` per flush. Wire `request_id` is `u64`; SDK starts at **1**. `request_id == 0` is illegal (NAK) — today’s instant `Ok(())` is out. Plugin restart = new session token = new ids. Same `SegmentId` + different sha256 is `ProtocolMismatch` from the **payload**, not a trailing catalog row. Compact still dedups by source offset (§9.4). |
| L3 | **One `SourcePayloadBatches` frame → one segment → one ACK.** Plugins batch for latency/throughput. Core persists and ACKs the frame it received. MUST NOT size- or time-batch in ingest (`WAL_BYTES_PER_FILE`, `WAL_MAX_DELAY_SECONDS`, live-buffer coalesce). **Today core does coalesce** (`Buffers::append_batches_to_live` until those knobs, then `random_str(16)` flush) — that is the cutover, not current desired behaviour. SDK 256 MiB frame split is a wire ceiling, not latency batching. Host `.with_submit_id(request_id)` on every task in the frame. Drop the `remaining` unit counter. |
| L4 | **Catalog index may trail.** Store `catalog` / `offsets` commit is async best-effort. Query is only as fresh as the Store pin. No strongly consistent read-after-write from ingest to query. |
| L5 | **WAL payload is authoritative for catalog rebuild; Store `catalog` / `offsets` are derived.** Recovery lists complete payloads and upserts with `PutCond::NotExists` (same sha) / `ProtocolMismatch` (different sha). Repeat discovery is idempotent. Never skip a complete payload. Do not use `max(seq)` as “we have everything.” |
| L6 | **Query and compaction share the indexer snapshot.** Unpublished Parquet is invisible. Compaction MUST NOT compact WAL objects the index has not yet accepted. |
| L7 | **Schema is not on the ACK path.** The WAL pin is the Arrow schema already encoded in each PART, identified by `PartitionKey.schema_fingerprint` (`wal_schema_fingerprint`: first 8 bytes of SHA-256, 16 hex, of field names/types/nullability). Indexer merge is additive union of those Arrow fields; type clash fail closed, order-independent. **MUST NOT** put pipeline `schema_id` on SEGF. `schema_id` is a Store generation (`PipelineMetadata` / `SchemaHead`, ALTER log). It is not reconstructable from WAL, and `max(schema_id)` would be an ordered merge, which this lock forbids. Keep SEGF v4. Workers and query learn schema from the index. |
| L8 | **Exactly-once logical materialization is compaction + Iceberg publish**, as one Store-writer commit (catalog checkpoint + dest snapshot). Ingest does not wait. One publisher: the single Store writer (L13). No TTL lease, no worker-id, no restored `leases` family. `COMPACTION_IN_FLIGHT` may stay as in-process single-flight inside that process; it is not a distributed fence. |
| L9 | **`GlobalTotalOrder` sources** (Postgres CDC, MySQL CDC, Delta Lake log) still emit **non-overlapping** in-flight units. Index lag is not a license for two consumers on one slot / binlog / Delta log. |
| L10 | **`CatalogSeq` is assigned when the indexer commits the `SegmentRow`, not at ACK.** It is not schema version. Do not use it as a cross-slice schema barrier. |
| L11 | **MUST NOT GC complete payloads that are absent from the catalog.** Today’s `gc_orphan_payloads` (delete anything not in `SegmentRow` once `FormatPhase::Clean`) would delete ACKed data. GC only incomplete MPU / `.seg.tmp`, checksum failures, or payloads a **published** compaction checkpoint has reclaimed. |
| L12 | **Only `catalog` and `offsets`/`checkpoints` rebuild from a WAL payload scan.** `schema` merge from segment pins is in L7. `stream_state`, `journal`, and `store_meta` are **not** WAL payloads. They stay on Manifold Store. Trailing ingest ACK does not make those families optional or wipe-safe. Compact still waits on the `stream_state` cursor ([processor](../../src/processor/mod.rs)). |
| L13 | **Single Store writer remains.** Ingest workers do not `ManifoldStore::commit`. The indexer (or the same process’s catalog task) is the only writer. `CatalogFence` stays on that writer. `writer.lock` / fjall exclusive open / memory process-lifetime are unchanged. Many ingest workers PUT/write WAL; they do not open a second fjall writer. |
| L14 | **`OffsetKey` is grouping identity only** (`namespace`, `partition` strings — struct unchanged). Kafka: `partition` = Kafka partition id; cursor = `offset_pos` u64. Kinesis: `partition` = shard id; cursor = sequence **token** (does not fit u64). MUST NOT stuff `{partition}:{offset}` or sequence into `OffsetKey.partition`. Record cursor is `OffsetCursor::{Pos(u64), Token(String)}` on the batch, SEGF map, and `CommittedOffset` (hard cutover of today’s u64-only `position` / `HashMap<OffsetKey, u64>`). Dedup uses `(OffsetKey, OffsetCursor)`. Do not `rsplit`. |

## 3a. Backends (normative)

Live engines on `main`. This RFC MUST work on every cell. There is no silent default (`WalStorage` parse fails closed; `mfd.store.type=dynamodb` fails closed).

| WAL (`WAL_STORAGE`) | Payload identity (L2) | ACK durability | Discovery for rebuild |
|---|---|---|---|
| **disk** (default) | `{DATA_DIR}/segment_buffer/segs/{segment_id}.seg` (`PipelinePaths::disk` / `PipelinePaths::segment`) | `DirectIoFile` tmp + `sync_data` + rename + `fsync_dir` | Directory list of complete `.seg` (not `.seg.tmp`) |
| **s3** | `s3://{wal_bucket}/{tenant}/{workspace}/{pipeline}/segments/{segment_id}.seg` | Complete object at that key (`put_or_reconcile`) | List/HEAD complete objects; ignore MPU leftovers. Keep a **code ceiling** (today `S3_WAL_LIST_CEILING = 500_000` fail-closed, not silent truncate). |

Bucket resolution stays today’s chain (`get_wal_s3_bucket`): `mfd.wal_s3_bucket` → `SKIPPR_WAL_S3_BUCKET` → `mfd.mfd_s3_bucket` / `SKIPPR_S3_BUCKET`. Sharing the lake/snapshot bucket is allowed. `WAL_STORAGE=s3` fail-closes only when the **resolved** bucket is empty. PUT, list, HEAD, GC, and discover cleanup MUST all use that resolved WAL bucket (today `engine.rs` discover cleanup deletes `get_wal_s3_prefix` on `get_mfd_s3_bucket()` — that is wrong when a dedicated WAL bucket is set).

Clash prevention is **prefix**, not bucket. WAL prefix is code-fixed (`get_wal_s3_prefix`, not operator-overridable): `{tenant}/{workspace}/{pipeline}/segments/`. **MUST NOT** put ingest-time `p_year=/p_month=/p_day=` hive columns in the object key (today’s `snapshot_body_key` uses `chrono::Utc::now()`; a midnight retry of the same `SegmentId` would land on a different key and break L2). Existing date-prefixed objects remain readable via `SegmentRow.location` until compacted.

Manifold-owned keys on the shared bucket are disjoint by construction (sibling path components). No other writer MAY put keys under `…/segments/`.

| Role | Prefix (same bucket OK) |
|---|---|
| WAL payload | `{tenant}/{workspace}/{pipeline}/segments/` |
| leftover EL `metadata.json` | `{tenant}/{workspace}/{pipeline}/metadata/` |
| dbt listing | `{tenant}/{workspace}/{pipeline}/dbt/` |
| deadletters | `deadletters/{tenant}/{workspace}/{pipeline}/` |
| query registry | `{tenant}/{workspace}/registry.json` |
| fjall store snapshots | MUST NOT be under `…/segments/` (if they use this bucket at all) |
| Iceberg warehouse / SlateDB Store URI | operator URI; fail closed if it **equals** the WAL prefix or is **nested under** `…/segments/`. Warehouse at bucket root (`s3://{bucket}`) sharing the bucket is legal. |

`WAL_STORAGE=clustered` / `memory` stay invalid. R2 as **WAL** is not a `WalStorage` variant; S3-compatible endpoints already go through the S3 client. Lake warehouse `WarehouseObjectStore::{File,S3,R2}` is dest, not WAL.

| Manifold Store | Role | Trailing catalog |
|---|---|---|
| **fjall** | Production KV on `{DATA_DIR}/manifold-store` | Indexer (or in-process catalog task) is the one `ManifoldStore` writer. `commit` is fjall `batch.commit()` (not fsync); `flush_durable` is `PersistMode::SyncAll`. Optional `SKIPPR_S3_BUCKET` store **snapshots** stay best-effort and MUST NOT fail ingest; recovery is still the fjall log + WAL payload scan, not snapshot restore. Same bucket as WAL is allowed; snapshot keys MUST NOT live under `…/segments/`. |
| **memory** | Tests and DST only (`MemoryManifoldStore`) | Process lifetime. Drop+reopen is empty. DST recovery MUST rebuild `catalog`/`offsets` from the WAL payloads in that test’s disk dir or S3 fixture — not assume in-memory rows survived. |
| **sled** | Leftover `{DATA_DIR}/db` migrate reader | Not a Store trait. Trailing catalog does not add a sled write path. Migrate into fjall unchanged. |
| **slatedb** | Object-store LSM; see [RFC 0002](0002-slatedb-manifold-store.md) | Same `ManifoldStore` trait. Catalog task is still the one writer. Not a second indexer KV. |
| **dynamodb / cloud-tables** | Gone | Stay gone. Not an index backend. |

**Not Manifold Store, must keep working:**

| Thing | Backends |
|---|---|
| Iceberg warehouse | `WarehouseObjectStore::{File, S3, R2}` |
| Iceberg catalog | `IcebergCatalogSpec::{Manifold(ManifoldLakeOpen { backend: ManifoldCatalogBackend::DynamoDb }), Glue, Filesystem}` — lake pointer, **MUST NOT** be selected via `mfd.store.type`. Dynamo here is Iceberg catalog, not Manifold Store. |
| EL leftover `metadata.json` | `ElStorageMode::{Local, S3}` import-only |
| Runtime plugin protocol | unchanged `SourcePayloadBatches` / `request_id` |

SlateDB is not a live backend on `main`. When it ships it is `ManifoldStore` ([RFC 0002](0002-slatedb-manifold-store.md)): same families, same fence/CAS conformance, not a second indexer KV.

## 4. Non-goals

- Clustered WAL, membership, ingest-writer leases, write quorum (`poc/clustered-ha`).
- A second ingest API, WASM engine, or plugin protocol besides runtime `SourcePayloadBatches`.
- Core splitting batches so each slice is its own ACK.
- Query listing the WAL directory/bucket as SoT (query still pins Store).
- A second catalog KV beside `ManifoldStore`.
- Remote Manifold Store (Dynamo, Cloud Tables, FDB) as the live engine.
- Making `stream_state` / `journal` rebuild from `.seg` scan.
- Electing a schema master or broadcasting schema on an ingest router.

## 5. Architecture

```text
  source plugins (async)
       │  SourcePayloadBatches { request_id, tasks }
       ▼
  ingest workers (stateless payload writers; no ManifoldStore::commit)
       │  validate / coerce against last index schema pin
       │  layout slices inside one segment
       │  durable WAL payload (disk .seg or S3 object), SegmentId from L2
       │  ACK plugin
       ▼
  WAL payloads  ──────── authoritative for catalog rebuild ────────
  PayloadLocation::{Disk, S3} · slices · offsets · schema pin · checksums
       │
       │  async, best-effort, rebuildable catalog/offsets
       ▼
  catalog task / indexer  (single ManifoldStore writer: fjall, memory, or slatedb)
       │  discover complete payloads · idempotent SegmentRow
       ▼
  Manifold Store  (catalog, offsets, schema merge, stream_state, journal)
       │
       ├─► mfd query / STREAM     (pin Store snapshot ∪ Iceberg)
       └─► compaction scheduler   (slice thresholds from catalog)
                │
                ▼
         fenced compactors (one publisher per slice)
                │  strip-read · offset dedup · Parquet
                ▼
         Iceberg snapshot + compaction checkpoint  (one logical commit)
```

Plugins MAY sit in customer infra or next to workers. They submit frames; they do not write the WAL. An ingest router, if present, **immutably forwards** whole frames. It does not interpret payload or split.

## 6. Ingestion

### 6.1 Stateless workers

Workers are ephemeral and horizontally scalable. Any worker MAY handle any frame except where L9 applies (the **plugin** serializes a global-order cursor).

Workers:

- validate / coerce against the last schema pin they have from the index (or the pin already on a retry of the same `request_id`)
- encode Arrow
- partition records into WAL **slices** inside the object (namespace, configured partition fields, event type, datetime, tenant, …)
- write one complete WAL payload (`PayloadLocation` for this `WAL_STORAGE`)
- ACK the plugin

A single source offset MAY contribute records to multiple slices **inside that one object**. That is not a split of the ACK.

### 6.2 WAL segment

SEGF (`MAGIC = b"SEGF"`, `VERSION = 4`; v3 remains readable). Disk and S3 persist the **same** `encode_snapshot` bytes (`write_payload_atomically` vs `put_or_reconcile`). No format bump for schema.

| Component | Contents (today → this RFC) |
|---|---|
| Data | Arrow IPC PARTs (`codec` u8 before `data_len` in v4) |
| Slices | One PART per `PartitionKey { sink_ref, namespace, partition, time, schema_fingerprint }` (`encoded.meta.num_partitions`, `SliceBitmap`) |
| Offsets | Body map `OffsetKey` → `OffsetCursor` (L14). `OffsetKey` is grouping only. |
| Schema | PART Arrow IPC is the field/type pin. `schema_fingerprint` (`wal_schema_fingerprint`) is on `PartitionKey` / `SliceDirEntry` as slice identity. `SegmentRow` has no `schema_id`. Do not add one. |
| Integrity | FOOT sha256; catalog `SegmentRow.payload_sha256` once indexed |
| Identity | `SegmentId` from L2; `PayloadLocation::{Disk { path }, S3 { bucket, key }}` |

`SegmentRow` fields (catalog, assigned at indexer commit — L10): `segment_id`, `seq` (`CatalogSeq`), `location`, `payload_len`, `payload_sha256`, `slice_count`, `done: SliceBitmap`, `offsets`, `checkpoints`, `epoch`, `version`.

**Payload identity keys (normative):**

| Backend | Complete object | Invisible |
|---|---|---|
| disk | `{DATA_DIR}/segment_buffer/segs/{segment_id}.seg` | `{id}.seg.tmp` |
| s3 | `{wal_bucket}/{tenant}/{workspace}/{pipeline}/segments/{segment_id}.seg` | incomplete MPU; **not** `{…}/p_year=YYYY/p_month=MM/p_day=DD/{id}.seg` as the identity |

Retry of the same in-flight frame **must hit that key**. If the identity object exists: matching sha256 = ACK without rewrite; mismatch = `ProtocolMismatch`. Disk MUST NOT `rename` over a complete `.seg` with different bytes. `put_or_reconcile` stays overwrite-PUT then GET (same-body `Found` is success).

`request_id` is `u64` per SDK session (`AtomicU64` from 1). `request_id == 0` is illegal. `SegmentId` = `{session_token}-{request_id}` (host UUID per plugin spawn, `SKIPPR_RUNTIME_SESSION_TOKEN_ENV`). Plugin death = new token = new segment. Compact still covers that window by source offset.

### 6.3 ACK protocol

Matches today’s runtime plugin all-or-nothing ACK (`register_request_ack` / `RuntimeIngestAck`), with the wait moved to **payload durable** (not `commit_new_segment` / `flushing_commit`):

1. Plugin sends `PluginDataFrame::SourcePayloadBatches { request_id: u64, tasks: Vec<Vec<RuntimeRawIngestBatch>> }`.
2. Empty-task frames ACK with no WAL (today). Non-empty: wait for **one** persist of the whole frame (drop `register_request_ack(..., non_empty_tasks)`).
3. Encode one SEGF (every task `submit_id = request_id`) and write it at the L2 identity key.
4. Payload durable → `RuntimeIngestAck { request_id, error: None }`.
5. Failure before that → NAK. Plugin retries the **same** `request_id` in this session.

`commit_new_segment` (`PutCond::NotExists` on `CatalogKey::Segment`, `PutCond::SeqAdvance` on `CatalogKey::Seq`, `flushing_commit`), offset overlay (`remember_committed`), and `persist_pipeline_schema` are not required to ACK. Overlay/index may trail.

Empty `tasks` / all-empty inner vecs: ACK with no persist (unchanged). `request_id == 0` with non-empty tasks: NAK, not today’s instant `Ok(())`.

Offset lookup against the (trailing) index is **advisory** and MUST NOT block ACK. A high-water mark MUST NOT imply every preceding offset is committed unless the source guarantees contiguous processing. L2 already makes same-session retry the same object.

### 6.4 Why this is still exactly-once WAL

Lost ACK in the **same plugin session** is the retry window L2 closes: same `SegmentId`, same write. Plugin process death allocates new `request_id`s from 1; that is a new segment. Compact still dedups by `(slice_id, source_key, source_offset)` (§9.4). Unique-per-attempt ids inside a live session are forbidden.

## 7. WAL indexing service

A catalog task (same process as ingest on self-hosted `DATA_DIR`, or a dedicated indexer for many payload writers) discovers complete WAL payloads and materializes `SegmentRow`s into Manifold Store.

It maintains:

- segment identifiers, locations, checksums
- segment-to-slice mappings and byte counts
- slice readiness statistics
- source-offset membership for advisory plugin lookup
- merged schema per namespace (see §8)
- index progress / recovery checkpoints

It reads WAL **metadata** rather than reprocessing Arrow unless recovery requires it.

### 7.1 Consistency

Indexing is asynchronous. It MUST:

- discover all complete objects
- reconcile missed notifications or listing cycles
- resume from a **closed** checkpoint (every object at or before that boundary is in the index, or the checkpoint is not installed)
- handle repeated discovery idempotently
- never permanently skip a committed object

S3 listing is not a frozen snapshot under concurrent PUT; disk directory listing races too. Discovery is a full list of complete payloads (disk: `.seg` not `.seg.tmp`; S3: complete objects under `{prefix}/`, plus leftover date-hive keys still named on `SegmentRow.location` until compacted). List ceiling stays in **code** (`S3_WAL_LIST_CEILING`). MPU leftovers / `.tmp` are invisible. Read payloads with `payload_bytes` (disk read / S3 GET) — do not reuse `payload_readable` (that helper is catalog-import only and hardcodes S3 `false`).

`wal_startup` today hydrates **from catalog** then `gc_orphan_payloads` if `FormatPhase::Clean`. Under this RFC: discover payloads not yet in catalog (L5), then GC only per L11.

The index is an acceleration layer. If it is wiped, a WAL scan rebuilds it. Query is empty or stale until that scan lands; that is accepted (L4).

### 7.2 CatalogSeq vs schema

If the index assigns a monotonic seq, it is **per discovery domain** (indexer progress), not a global ingest barrier and not `schema_id`. Pipeline `schema_id` stays on Store (`persist_pipeline_schema`). The WAL pin is PART Arrow + `schema_fingerprint`.

## 8. Schema

Namespace schema is shared across workers (one dest table). WAL shards / slices are not.

### 8.1 Pin and merge

- Each PART already carries its Arrow schema. `schema_fingerprint` identifies that shape on the slice key (`PartitionKey`). That is the WAL pin. Pipeline `schema_id` is Store-only.
- ACK does not wait for `persist_pipeline_schema` (prefix rewrite of `StoreFamily::Schema` `{pipeline}/…`, `commit` + `flush_durable`, not `PutCond::Version`).
- The indexer applies a **commutative merge in memory** (additive union of Arrow fields from PARTs; type clash fail closed; not `max(schema_id)`), then **one prefix rewrite** of `StoreFamily::Schema` `{pipeline}/` (`persist_pipeline_schema`). One Store writer (L13) serializes that write — `PutCond::Version` per node is extra. Page the prefix scan; do not `query_prefix(..., usize::MAX)`.
- Query and other workers pull schema from the index (serialize miss, version behind, Iceberg conflict).

This replaces the in-process `EVOLUTION_LOCKS` mutex. Iceberg dest evolve stays its own OCC (`CatalogCommitConflicts` retry). Compact refreshes Store merge and dest schema; it does not invent columns.

### 8.2 Races

| Race | Resolution |
|---|---|
| Worker A writes new column, indexer still on old schema | A’s object is durable. Query omits it until indexed. Merge is additive; old-shape objects remain valid (new fields null at compact). |
| A and B add different columns | Indexer union → both columns. Order of discovery must not matter. |
| A and B add the same name, different types | Fail closed. No silent widen, no winner-by-worker. |
| Worker dies after WAL PUT, before ACK | Plugin retries same `request_id`. Schema pin is on the object. |
| Same namespace, two Arrow shapes in one frame | Illegal. One fingerprint per namespace per object. Different namespaces in one frame are normal (one PART each). |

Do not fence schema to one host. Do not put schema on the ingest router.

Schema persist stays a prefix rewrite on the Store writer. Not on the ACK path. Do not add a second schema CAS.

## 9. Compaction

### 9.1 Scheduling

The indexer tracks unmaterialized bytes per slice. When a slice meets thresholds (bytes, segment count, time, output-file-size), it schedules a compaction task. Duplicate submissions are harmless. Strip-reading of existing WAL slices is retained.

### 9.2 Ownership

The Store writer is the only publisher (L8, L13). Different slices may compact concurrently **inside that process**; commits still serialize on `CatalogFence`. `COMPACTION_IN_FLIGHT` is enough as in-process single-flight. MUST NOT restore the deleted `leases` family. MUST NOT add TTL worker leases in this RFC. Many-compactor processes are a later RFC.

### 9.3 Execution

1. Take in-process single-flight for the slice (Store writer).
2. Load last committed compaction checkpoint from **published** metadata (not uncommitted index memory).
3. Restore per-slice dedup state.
4. Strip-read outstanding slice contributions from WAL objects **in the indexer snapshot**.
5. Exclude already-materialized source identities.
6. Write immutable Parquet.
7. Atomically publish Iceberg snapshot + compaction checkpoint (one Store-writer commit).
8. Drop the in-process single-flight.

Unpublished artifacts are ignored and GC’d later. A second process is not a publisher in this RFC.

### 9.4 Deduplication

Domain is the **slice**. Conceptual key:

```text
(slice_id, source_key, source_offset)
```

Respect plugin semantics (S3 object + version, Kafka topic/partition/offset or proven contiguous range, file identity + position, HTTP event id when present).

A source unit MAY contribute to multiple slices; each slice dedups its own contribution. If one unit contributes multiple records to the **same** slice, mark the offset processed only after the **complete** contribution in that object, not after the first record.

Dedup key is `(OffsetKey, OffsetCursor)` (L14). Kafka partition id and Kinesis shard id live in `OffsetKey.partition`. Kafka offset is `OffsetCursor::Pos`. Kinesis sequence is `OffsetCursor::Token`. Do not `rsplit` stuffed strings.

Because L2 makes ingest retries the same object, compact does not need a second ingest-duplicate map for one `request_id`. Source-offset identity remains required for plugin re-reads and for a **new** session that re-emits the same source window.

## 10. Query

`mfd query` / `STREAM` / Flight pin:

- current Iceberg snapshot (as today)
- **plus** WAL slices present in the **indexer snapshot**
- not objects that exist only in the bucket

Product: ingest is durable when the object store says so; live query is durable when the indexer says so. Those clocks may differ.

This is a deliberate downgrade from today’s Store pin (strongly consistent Iceberg ∪ WAL on the writer host). Public “rows the moment they are ingested” copy does not apply until the indexer has the object.

Because L2 forbids distinct duplicate objects for one `request_id`, query does **not** need ingest-duplicate elimination of overlapping WAL segments for lost-ACK retries. It still MUST:

- hide WAL rows already in the Iceberg snapshot for that slice (today’s compact-reconcile)
- not show unpublished Parquet
- not show unindexed WAL

## 11. Recovery

| Failure | Action |
|---|---|
| Ingest worker | No local Store. Plugin retries same session `request_id`. |
| Indexer / catalog task | Restore last closed checkpoint, reconcile complete payloads for this `WAL_STORAGE`, resume. |
| Fjall wiped, disk WAL intact | Rebuild `catalog`/`offsets` from `.seg` scan. `stream_state` / `journal` / `schema` ALTER are **not** in `.seg` (L12) — that is Store loss, not WAL loss. |
| Fjall wiped, S3 WAL intact | Same rebuild from complete objects. |
| Memory store drop+reopen | Empty KV. DST MUST scan the test WAL payloads back into memory catalog. |
| Sled leftover `{DATA_DIR}/db` | Migrate into fjall as today; not a rebuild source of WAL payloads. |
| Compactor (same Store writer) | Restore last **published** checkpoint, reprocess outstanding indexed contributions. |
| Partial Parquet | Ignored. Last published checkpoint remains authority. |

## 12. Source plugins and sharding

This table is the horizontal-scale map: which plugins can emit independent L3 frames so different workers ingest them without overlapping a global cursor (L9). Compaction slices (datetime / tenant) are a **different** axis and apply to every source. `OffsetKey.partition` is the grouping id (L14).

`SourceOrderModel` is `src/plugins/cdc.rs`.

| Plugin | Order | Shard? |
|---|---|---|
| kafka | StableKeyScoped | **Yes** — Kafka partition (`OffsetKey.partition` = partition id, L14). Plugin already batches. |
| kinesis | StableKeyScoped | **Yes** — Kinesis shard (`OffsetKey.partition` = shard id, L14). Already buffers per shard. |
| dynamodb | StableKeyScoped | **Yes** — scan segment; CDC stream shard (`consume_shard`). |
| mongodb | StableKeyScoped | **Yes** — per collection (one change stream). One collection = one unit. |
| file | UnsupportedForFinalState | **Yes** — per file. |
| s3 | UnsupportedForFinalState | **Yes** — per object. |
| sftp | UnsupportedForFinalState | **Yes** — per file. |
| sqs / sns / eventbridge | UnsupportedForFinalState | **Yes** — per message / hashed queue. |
| postgres | GlobalTotalOrder | **Snapshot: yes** (by table). **CDC: no** — one replication slot / LSN unless extra slots at the source. |
| mysql | GlobalTotalOrder | **Snapshot: yes** (by table). **CDC: no** — one binlog consumer. |
| delta_lake | GlobalTotalOrder | **CDC: no** — one Delta log. Independent tables may snapshot separately. |
| mssql, clickhouse, redshift, motherduck, http_client | UnsupportedForFinalState | **Yes** — by table / namespace. |
| amqp | UnsupportedForFinalState | **Yes** — hash routing key / queue. |
| mqtt | UnsupportedForFinalState | **Hash only** until `OffsetKey.partition` is topic, not a counter. |
| http_server, otlp, statsd | UnsupportedForFinalState | **Hash only** — no native partition. |
| websocket, socket | UnsupportedForFinalState | **Hash only**, or one unit per connection. |
| stdin, pcap | UnsupportedForFinalState | **No** — single stream. |
| adroll_ads, apple_search_ads, bing_webmaster_tools, google_ads, google_analytics, google_pagespeed, google_search_console, hubspot_crm, linkedin_ads, meta_ads, meta_instagram_ads, revolut_business, shopify_admin, stripe, sumup, x_ads, xero_accounting | UnsupportedForFinalState | **Yes** — by resource stream / `SourceNamespaceContract`. One stream = one cursor. Do not mix two Stripe resources in one frame. |

Native yes with smallest protocol change: kafka, kinesis, dynamodb CDC, file / s3 / sftp, mongodb per collection.

A router is optional. If used, it forwards whole frames to any worker and MUST NOT split.

## 13. Required invariants

1. **Acknowledged means durable WAL.** Every ACKed `(session token, request_id)` exists as one complete object at the L2 identity key.
2. **Same `{session_token}-{request_id}` is one `SegmentId`.** Retry in that session does not create a second identity. A new plugin session may.
3. **WAL is authoritative.** Index lag or wipe is not data loss.
4. **Query omits unindexed WAL.** That is correct under L4/L6, not a bug.
5. **Slice isolation.** Different slices compact independently.
6. **Single publisher.** The Store writer is the only process that may commit a slice compaction.
7. **Atomic progress.** Dedup state and Iceberg output advance together.
8. **Workers restart without local process state.**
9. **Frames are atomic.** No core split.
10. **Global-order cursors do not overlap in flight.**
11. **Schema merge is commutative.** Type clash fails closed.

## 14. What this changes on `main`

| Component | Today (`main`) | This RFC |
|---|---|---|
| Ingest ACK | `persist_snapshot` returns only after payload **and** `commit_new_segment` + `remember_committed`. Disk: `write_payload_atomically` then catalog. S3: catalog-hit skip PUT; else PUT (`snapshot_body_key` date hive) then `persist_s3_segment` catalog. `flushing_commit` = fjall `commit_durable`. | Return after payload durable at the **identity key**; catalog async (L1) |
| WAL identity | `Helpers::random_str(16)` per live flush; S3 key `{prefix}/p_year=/p_month=/p_day/{id}.seg` | `SegmentId` = `{session_token}-{request_id}`; disk `{DATA_DIR}/segment_buffer/segs/{id}.seg`; S3 `{prefix}/{id}.seg` with no date hive (L2) |
| Multi-task ACK | `register_request_ack(request_id, non_empty_tasks)`; `request_id == 0` instant Ok | One persist, one ACK; `request_id == 0` illegal |
| Coalesce | Live buffer merges many `submit_id`s until `WAL_BYTES_PER_FILE` / `WAL_MAX_DELAY_SECONDS` | Plugins batch; core persists the received frame. Those knobs are ingest-out. |
| Manifold Store | `store_for_config` always `FjallManifoldStore::open({DATA_DIR}/manifold-store)`; ignores YAML/`SKIPPR_STORE_TYPE` at open. CLI `--store-type` exists (`ManifoldStoreKind` = fjall only). On ACK path; query pin | Trailing `catalog`/`offsets`; query still pins Store (L4, L6). Open still one writer. Slatedb is RFC 0002. |
| Orphan GC | `gc_orphan_payloads` if `FormatPhase::Clean` | Forbidden for complete unindexed payloads (L11) |
| Schema | In-process `EVOLUTION_LOCKS` + `persist_pipeline_schema` prefix rewrite; SEGF PART fingerprint + Arrow | Indexer unions PART Arrow; Store write not on ACK (L7). No SEGF `schema_id`. |
| Compaction | `COMPACTION_IN_FLIGHT` DashMap; writer-host strip read | Same process as Store writer; Iceberg + checkpoint one commit (L8). Still reads Store pin. |
| `CatalogFence` | Local single-node on every catalog commit | Stays on the **single Store writer** (L13). Slice publish fence is separate. |
| WAL S3 bucket | `mfd.wal_s3_bucket` → `SKIPPR_WAL_S3_BUCKET` → `SKIPPR_S3_BUCKET` | Same chain. Same bucket is allowed. Prefixes stay disjoint (`…/segments/` is WAL-only). Discover cleanup uses the resolved WAL bucket. |
| Manifold Store KV lock | No remote Store, no sharding, no multi-writer ingest | Trailing catalog + many **payload** writers. Still one Store writer. No remote Store. No sharding of Store. |

Single-process `DATA_DIR` / fjall remains the self-hosted default. Do not leave both ACK paths (hard cutover).

## 15. Implementation sketch

| Piece | Change |
|---|---|
| Runtime plugin host | ACK after payload durable; reject `request_id == 0`; do not wait for Store |
| WAL identity | `{session_token}-{request_id}`; drop `random_str(16)` per flush; drop date hive from `snapshot_body_key` |
| Live segment writer | One frame, one persist; no `WAL_BYTES_PER_FILE` / `WAL_MAX_DELAY_SECONDS` |
| WAL format | Keep SEGF v4 Arrow + slice directory. Pin = PART Arrow + `schema_fingerprint`. No v5 / no header `schema_id`. |
| Catalog task | List complete payloads for **both** `WalStorage` variants; idempotent `SegmentRow`; schema merge |
| Store | Existing `ManifoldStore` (memory, fjall). Derived `catalog`/`offsets`. Not a second KV |
| Scheduler | Slice readiness from catalog → compaction tasks |
| Compactor | Store writer; strip read; offset-aware dedup; Iceberg + checkpoint one commit |
| Query | Pin Store snapshot, not directory/bucket listing |
| Startup | Rebuild missing catalog rows from payloads; L11 GC |
| DST / memory store | Rebuild catalog from test WAL after drop+reopen |
| Kafka / Kinesis | `OffsetKey.partition` = partition / shard; `OffsetCursor` cutover (L14) |

## 16. Open implementation choices (not contracts)

1. **Discovery transport** — periodic list is enough; a write notification is an optional accelerator. List ceiling stays in code.
2. **Iceberg commit payload** that carries consumed WAL boundary + dedup checkpoint (Manifold/Glue/Filesystem catalogs, File/S3/R2 warehouses).

Not open: many compactors; timeout leases; `schema_id` on SEGF; hashing `PipelineKey` into `SegmentId`; ingest size/time batching; stuffing cursors into `OffsetKey`; `PutCond` schema CAS; remembered `random_str` SegmentId.

## 17. Target

Stateless WAL payload writes on disk and S3, exactly-once retry per in-flight `request_id`, trailing Manifold Store catalog (memory and fjall), query as fresh as that Store pin, Store-writer compaction per slice, exactly-once logical materialization into Iceberg.

Distributed coordination is **not** the ingest ACK path. Store remains one writer. Catalog/offsets rebuild from WAL. `stream_state` and `journal` do not.
