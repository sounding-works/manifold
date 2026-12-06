# Manifold Store KV

Lock for [skipprd/manifold#19](https://github.com/skipprd/manifold/issues/19). Dated 2026-10-31, amended the same day after cluster/leases left `main`.

This file is the authority for Manifold Store. If this page and the issue body, README, CHANGELOG, or other maintainer pages disagree, this page wins. Do not duplicate the lock in the issue body.

## Hard constraints

- **No central coordination.** Manifold Store is a local KV on the writer host. There is no remote table that other nodes consult to decide who may write, who is primary, or what the catalog contains.
- **No DynamoDB Manifold Store backend.** `mfd.store.type=dynamodb`, `--features offset-store-dynamodb` as a store, and `crates/mfd-offset-store-dynamodb` as WAL catalog / offsets / fence authority MUST NOT exist after this cutover. Dynamo as a *source connector* or as a ManifoldLake Iceberg *destination catalog table* is a different product; it is not Manifold Store. Plugins and e2e **MUST NOT select an Iceberg catalog backend via mfd.store.type** / `SKIPPR_STORE_TYPE` / `SKIPPR_STORE_NAME`.
- **No clustered WAL, membership, writer leases, or write quorum.** Those left `main` for `poc/clustered-ha`. Do not put them back as a store family.
- **No multi-writer.** One process writes the store for a `DATA_DIR`. Transforms, aggregations, materialized views, WAL catalog commits, and schema evolution share that writer.
- **No sharding.** `PipelineKey` is identity. Do not add shard-scoped leases or entity-hash ownership “for later.” Multi-writer is not the plan, so sharding has no job.
- **One live KV trait.** All live access (ingest, offsets, schema, stream_state, catalog, DDL migrate journal, extra readers, recovery reopen) is `ManifoldStore` / `ManifoldStoreRead`. Callers MUST NOT `sled::open`, `Database::builder`, `slatedb::Db`, or a second KV API. The only `sled::open` is leftover `{DATA_DIR}/db` inside `sled_migrate`. The only `Database::builder` is the fjall impl (`FjallManifoldStore` writer, `FjallReadStore` extra-reader pin). The only `slatedb::Db` is `SlateDbManifoldStore` / `SlateDbReadStore`. Recovery is drop+reopen that impl and replay **its** log — not a second access pattern.
- **Reads may be many.** In-process today (ingest, instream transforms/aggs, client SQL). Extra reader processes later. Writes stay single-node.
- **Ephemeral hosts without a durable DATA_DIR are unsupported for fjall.** They are **supported for slatedb** if the Store URI is durable object storage (S3/R2). WAL payloads still follow `WAL_STORAGE`. Same **bucket** as WAL is allowed; Store object prefix MUST NOT equal or nest with `{tenant}/{workspace}/{pipeline}/segments/` or the Iceberg warehouse (S6).

## Today on `main`

This cutover is the live code. Clustered WAL, gossip membership, writer leases, and replica Flight WAL pins stay gone. Manifold Store live impls are **memory**, **fjall**, and **slatedb**. Leftover `{DATA_DIR}/db` is a read-only sled migrate, not a Store trait. `mfd.store.type=dynamodb` fails closed. WAL payloads are disk or S3. Writer OCC is `CatalogFence` on trait commit. `stream_state` and shredded `schema` are families on that trait. Leftover `metadata.json` is import-only.

This lock is not a return of HA writes.

## Backends

| Kind | Role | Store trait |
|---|---|---|
| **memory** | Tests and DST | Yes (process lifetime, writes) |
| **fjall** | The durable local default | Yes (writes). Auto-tune compaction in code. No `FJALL_*` / `ROCKSDB_*` env knobs. |
| **slatedb** | Object-store LSM (S3/R2; `file://` is dev/test) | Yes (writes). One `Db` per Store URI/prefix. No `SLATEDB_*` impl knobs. `flush_durable` waits for object durability. |
| **sled** | Leftover `{DATA_DIR}/db` | **not a Store trait implementation.** Open read-only. Prefix-iterate trees into fjall. Never commit, never create new sled trees as the live store. |

Live trait impls are **memory**, **fjall**, and **slatedb**. All MUST pass the same conformance suite (conditional commit, prefix scan, reader pin). Writer OCC is CatalogFence on trait commit. It is not a lease store, not membership, and not a Dynamo row. Readers do not take a write fence; they pin a seq / snapshot for the query. Extra fjall readers copy `fjall/`; slatedb readers use the crate read path (`DbReader`). Still one writer.

RocksDB (including secondary) is out. Remote KV (Dynamo, Cloud Tables, FoundationDB, …) is out as Manifold Store. SlateDB is an **embedded** LSM whose SSTs live on object storage, not a second catalog API. No `SlateDbCatalog` type beside `SlateDbManifoldStore`.

Config after cutover: default is fjall on `DATA_DIR`. `type: slatedb` is explicit and requires `mfd.store.uri`. `mfd.store.type=dynamodb` fails closed. mfd.store.type=sled after cutover maps to fjall (leftover YAML; sled is detected on disk, not chosen as an engine). `sled` is not an operator live-engine choice. One live engine per `DATA_DIR`: fjall dir + slatedb type (or a non-empty SlateDB prefix + fjall type) fail closed. No dual-write. A slatedb `DATA_DIR` with leftover sled fail-closes (“migrate on fjall first”).

## Keyspaces (same recovery)

| Family | Role |
|---|---|
| `store_meta` | Format version, sled-migrate cursor, schema-import cursor, snapshot seq, `telemetry/deployment_id` (replica of `~/.mfd/deployment_id`), `telemetry/last_post_unix` |
| `catalog` | Live WAL (`CatalogKey`: segments, index, compaction, seq, format) |
| `offsets` / `checkpoints` | Source resume; CDC envelopes; rebuildable from catalog |
| `stream_state` | MV / aggregate checkpoint; cursor in the same txn as measures |
| `schema` | Shredded pipeline metadata (replaces `metadata.json`) |
| `journal` | DDL migrate SQL journal on `ManifoldStore` (`StoreFamily::Journal`); not OffsetStore |

Do not add a `leases` family, membership rows, or cluster ids. Single writer + `CatalogFence` is the write authority.

## Single writer, many readers

**Writes** (one node, one process): ingest catalog commit, startup offset republish, schema evolution, stream-processor apply, compaction reclaim, migrate-journal on `ManifoldStore`.

**Reads** (many, overlapping):

- Instream transforms (stateless SQL) and keyed compute (`stream_state` + WAL catalog)
- Client SQL (`mfd query`, Flight SQL live-WAL tickets, Iceberg ∪ WAL)
- Later: extra **reader processes** against the same catalog, MV, and other families (not writes)

Those readers MUST share the trait (prefix scan + pin). They MUST NOT open a second store design, a replica Flight WAL leaf, or a central coordinator. Extra reader processes implement `ManifoldStoreRead` (`FjallReadStore` / `SlateDbReadStore`). Copying flushed `fjall/` is private to the fjall impl, not a second KV API.

This milestone: one OS writer. Fjall takes `writer.lock`. SlateDB writer is `Db::open` (object-store epoch fences the previous writer). Extra reader processes pin a flushed copy of `fjall/` or open SlateDB `DbReader` and MUST NOT take `writer.lock` or bump the writer epoch. A second OS process that wants to **write** the same fjall `DATA_DIR` fail-closes. On SlateDB, a second writer open fences the previous writer.

Log replication is out of this ticket; the trait and key layout MUST NOT assume a single in-process reader, and MUST NOT grow write-side sharding to fake it.

## Sled migration (keep sled, no write path)

Do not delete the sled crate or the ability to **read** `{DATA_DIR}/db` in the same change as fjall. Existing production directories are sled. Killing sled before migrate would strand them.

On start:

1. Open or create fjall under `DATA_DIR` (the live store).
2. If `{DATA_DIR}/db` is a sled database, open it with sled 0.34 `open` (that crate has no read-only mode). MUST NOT insert, commit, or create sled trees. The live store is fjall.
3. Copy remaining sled trees into fjall using `store_meta` migrate cursor. Production ingest, transforms, and query keep running against **fjall**. Lookups that miss in fjall MAY read sled until that key is copied (then fjall wins).
4. Log at **info**, periodically and at completion: sled → fjall, keys remaining, trees done. Operators should see progress on a live workload, not a maintenance window.
5. When the cursor says complete: fsync, archive `{DATA_DIR}/db` to `db.sled-migrated-<seq>`, stop opening sled.

Crash mid-migrate: next start resumes from the cursor. Do not fail closed merely because sled and fjall both exist — that is the in-progress state. Fail closed only on unreadable sled, fjall open errors, or a migrate cursor that disagrees with checksums.

Golden fixture functional tests + DST: success, crash+retry, concurrent ingest during copy, second **writer** process fail-closed, leftover sled after archive ignored.

## `metadata.json` → `schema` family

Stop rewriting the whole `PipelineMetadata` JSON on every evolution.

```
schema/{pipeline}/head
schema/{pipeline}/ns/{namespace}/node/{field_id}   # one node + child id list, not child bodies
schema/{pipeline}/ns/{namespace}/contract
```

An evolution writes **O(depth of the changed path)** (leaf + ancestors + `head.schema_id`), not O(tree). Reconstruct in-memory with a prefix scan at load/pin. Per-record ingest still uses in-memory `METADATA`.

**Startup import (local file and S3).** Today the object key is `{tenant}/{workspace}/{pipeline}/metadata/metadata.json` via the storage adapter (`mfd_el_storage_mode` local or S3). On start, if `schema/.../head` is missing:

- Import the JSON that exists (disk, S3, or both).
- If local and S3 both exist and **checksums differ, fail closed**. Do not pick a winner.
- If only one exists, import that one.
- Record the cursor in `store_meta`, then stop treating `metadata.json` as authority.

Same transparent info log as sled migrate. After cutover there is no shadow `metadata.json` write. A later start that still sees the file/object and a live `head` MUST NOT dual-write; JSON is leftover.

## Recovery

Keep SEGF as the ingest log. KV is a checkpoint. On crash: reopen the live `ManifoldStore` impl, replay **its** log (fjall disk log, or SlateDB object WAL/SST). MUST NOT recover via sled, a second fjall open outside the impl, OffsetStore journal methods, or a fjall snapshot dump. SlateDB recovery is reopen+replay against the Store prefix.

## Snapshots

`mfd.mfd_s3_bucket` / `SKIPPR_S3_BUCKET` is **optional fjall store snapshots only**. If unset, `{DATA_DIR}/store-snapshots/`. WAL payloads stay on disk or `SKIPPR_WAL_S3_BUCKET`. Snapshot PUT is best-effort and MUST NOT fail ingest. Open ignores snapshots and replays the local fjall log. Those dumps are **not** SlateDB SoT.

S3 WAL is payload durability, not Manifold Store coordination. Plugin ACK does not wait for SlateDB `await_durable` (RFC 0001).

## What is not Manifold Store

| Thing | Where it lives |
|---|---|
| WAL payload bytes | `.seg` on disk or S3 objects |
| Iceberg data files | Warehouse URI |
| ManifoldLake / Glue Iceberg catalog pointers | Destination catalog (own config; **MUST NOT select an Iceberg catalog backend via mfd.store.type**) |
| Writer leases / membership / ClusterId | Deleted on `main`; stay deleted |

## DST

Every family: fence/CAS/prefix; schema shred byte-size + reconstruct; stream_state cursor atomicity + reclaim-hold; before/during/after txn crash drop+reopen; snapshot written but recover from **log**; sled concurrent migrate; metadata.json local + S3 import including checksum-mismatch fail-closed; `dynamodb` store type fails closed; leftover `type: sled` maps to fjall. **One** `assert_mfd_store_full` / `assert_mfd_store_durable` suite on memory, fjall, slatedb InMemory, and slatedb `file://`. Product E2E: fjall is the default engine on existing jobs; slatedb File→Duckdb `file://` smoke plus Store-on-R2. no `leases` family; no shard keys. No `SLATEDB_*` impl env knobs.

## Out of this ticket

Log replication; RocksDB; Dynamo as store; payloads in the KV; DataFusion over `stream_state` ([#32](https://github.com/skipprd/manifold/issues/32)). Public customer docs (`docs/docs/configuration/manifold-store.md`) ship with this cutover.

## Cutover

This table is history of the cutover, not a second live design. The right column is `main`.

| Before | After (live) |
|---|---|
| sled exclusive open (Dynamo optional) | fjall default; slatedb when `type: slatedb` + uri; leftover sled is a migrate reader (not a Store trait); Dynamo store gone |
| `metadata.json` local / S3 whole document | `schema` family, shredded; one-way import on start; checksum mismatch fail-closed |
| `SKIPPR_S3_BUCKET` schema + misc | snapshots only |
| `stream_state` raw sled tree | family on the trait |
| OffsetStore journal get/fetch_and_update | `StoreFamily::Journal` on `ManifoldStore` |
| clustered WAL / leases | already gone; do not restore |
| second process | second **writer** fail-closes; extra **reader processes** allowed by the trait later |
| Iceberg catalog via `mfd.store.type` | lake catalog has its own config |
| `TXN_MAX_OPS` / `ROW_MAX_BYTES` Dynamo leftover ceilings | gone; fjall catalog commits are unbounded |
