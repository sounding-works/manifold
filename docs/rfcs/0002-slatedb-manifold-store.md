# RFC 0002: SlateDB implementation of ManifoldStore

- **Status:** Implemented (this slice)
- **Date:** 2026-12-05
- **Depends on:** [RFC 0001](0001-distributed-wal-ingest-compaction.md) (trailing catalog, ACK ≠ Store)
- **Amends:** [Manifold Store KV](../docs/maintainers/manifold-store-kv.md) — live impls become **memory**, **fjall**, and **slatedb**. “Remote KV is out” still forbids Dynamo / Cloud Tables / FDB as Store. SlateDB is an **embedded** LSM whose SSTs live on object storage, not a second catalog API.
- **Does not** add a `leases` family, clustered WAL, or a second ingest path

## 1. Summary

Add `SlateDbManifoldStore` as a third `ManifoldStore` / `ManifoldStoreRead` implementation in `mfd-wal-catalog`. Same families, same `CatalogFence`, same `PutCond` via `CatalogView`, same conformance tests as memory and fjall.

Fjall stays the default on `{DATA_DIR}/manifold-store`. SlateDB is the object-store-backed engine for hosts that must not treat local disk as Store SoT (RFC 0001 hosted path: S3/R2 WAL payloads + trailing catalog).

Callers (`store_for_config`, `Offsets::init`, schema, journal, `stream_state`, query pin) keep talking to the trait. They MUST NOT name `slatedb::Db`.

## 2. Motivation

Today `store_for_config` always opens `FjallManifoldStore` on `{DATA_DIR}/manifold-store` (`src/helpers/offsets.rs`). Extra readers copy the `fjall/` tree (`FjallReadStore`). Optional `SKIPPR_S3_BUCKET` snapshots are best-effort and are **not** recovery SoT.

That forces a durable `DATA_DIR` for catalog, schema, `stream_state`, and the DDL journal even when `WAL_STORAGE=s3`. RFC 0001 lets catalog trail WAL payloads; it still needs a Store that can survive throwing the ingest host away.

SlateDB is an embedded LSM that writes WAL + SSTs to an `object_store` (S3, R2, filesystem, in-memory). It already:

- atomically `WriteBatch`s (`Db::write`)
- waits for object durability (`WriteHandle::await_durable` / `Db::flush`)
- prefix-scans (`Db::scan`)
- pins a consistent view (`Db::snapshot`)
- fences older writers on open (manifest epoch + WAL `If-None-Match`)

That maps onto `ManifoldStore::{commit, flush_durable, pin, get, query_prefix}` without a new KV product.

## 3. Non-goals

- DynamoDB, Cloud Tables, FoundationDB, or D1 as Manifold Store
- Multi-writer Store (SlateDB open fences the previous writer; that is fail-closed, not shared write)
- Changing `ManifoldStore` to async
- Dual-write fjall + SlateDB
- Using `mfd.store.type` to select an Iceberg catalog
- Sharing the WAL payload **prefix** (`…/segments/`) or leftover `…/metadata/` / `…/dbt/` keys with SlateDB SSTs. Same **bucket** as `SKIPPR_S3_BUCKET` / WAL fallback is allowed.
- Sharding SlateDB by Kafka partition / Kinesis shard / S3 object prefix (S12)
- Restoring a `leases` family; ingest-writer membership stays deleted
- Making `stream_state` / `journal` rebuild from WAL `.seg` (RFC 0001 L12). Those families live in this Store, so they become object-durable with SlateDB, not WAL-derived.

## 4. Locked contracts

| # | Lock |
|---|---|
| S1 | **One trait.** `SlateDbManifoldStore` implements `ManifoldStore` + `ManifoldStoreRead`. `CatalogView` remains the only `WalCatalogStore` adapter. No `SlateDbCatalog` type beside it. |
| S2 | **Same keyspaces.** `StoreFamily::{StoreMeta, Catalog, Offsets, StreamState, Schema, Journal}` only. `query_prefix(b"leases/")` stays empty. |
| S3 | **Same conformance.** `assert_mfd_store_conformance` and `assert_wal_catalog_conformance` MUST pass on SlateDB (including `CatalogError::Fenced` for a stale `CatalogFence`). DST store cells that today open fjall get a SlateDB sibling, not a skip. |
| S4 | **Default remains fjall.** Unset / `type: fjall` → fjall. `type: slatedb` is explicit. `type: sled` is invalid (RFC 0003 C1). `type: dynamodb` stays invalid. |
| S5 | **Hard cutover on a `DATA_DIR`.** One live engine. If `{DATA_DIR}/manifold-store/fjall` exists and type is `slatedb`, fail closed. If type is `fjall` and a configured Store URI / `{DATA_DIR}/slatedb` is already live, fail closed. No dual-write, no silent fallback, no migrate in this RFC. |
| S6 | **Store object prefix ≠ WAL payload prefix ≠ Iceberg warehouse.** Mixing `.seg` objects with SlateDB WAL/SST keys is illegal. Same **bucket** as WAL / `SKIPPR_S3_BUCKET` is allowed (RFC 0001 WAL fallback). Config names the Store URI/prefix; it MUST NOT **equal** `{tenant}/{workspace}/{pipeline}/segments/` or be **nested under** it. WAL prefix MUST NOT be nested under the Store URI. Iceberg warehouse MUST NOT equal or nest under `…/segments/`. Bucket-root warehouse (`s3://{bucket}`) sharing the bucket is legal. |
| S7 | **`flush_durable` waits for object-store durability**, not memtable/WAL-in-RAM. Map to `await_durable` on the commit batch or `Db::flush`. Query `pin()` after `flush_durable` must not see later commits (same as fjall snapshot). |
| S8 | **Single writer, many readers.** Writer: `Db::open` (SlateDB fences older epochs). Extra OS-process readers: SlateDB read path (`Db::open` is writer; readers use the crate’s read-only/snapshot API, not a copied `fjall/` tree). Readers MUST NOT take a local `writer.lock` as the SoT fence — object-store epoch is. |
| S9 | **`ManifoldStore` stays sync.** The impl may `block_on` a dedicated runtime / existing `Handle`. Nested `block_on` on the ingest runtime thread fail-closed. Do not async-ify the trait in this RFC. |
| S10 | **No impl env knobs.** L0/SST/WAL bytes, flush interval, and scan page size are auto-tuned under **code** ceilings (Tiger Style). No `SLATEDB_*` / `FOO_BATCH_SIZE` operator knobs. Product config is: type, object-store URI, prefix, credentials (same secret pattern as R2 warehouse). |
| S11 | **RFC 0001 ACK path unchanged.** Plugin ACK does not wait for SlateDB `await_durable`. Catalog task commits this Store asynchronously. `flush_durable` still exists for query pins and shutdown. |
| S12 | **One SlateDB `Db` per Store URI/prefix.** MUST NOT open a shard per Kafka partition, Kinesis shard, S3 prefix, or `PipelineKey`. Concurrent ingest is concurrent WAL PUTs (RFC 0001). Store stays one writer (RFC 0001 L13). |
| S13 | **`file://` is dev/test only.** `mfd.store.uri: file://…` (e.g. `{DATA_DIR}/slatedb/`) is still type `slatedb`, not a fourth kind. Production is S3/R2. Doctor/docs say so; do not fail-closed a file URI (laptops). |

## 5. Trait mapping

`ManifoldStore` today (`crates/mfd-wal-catalog/src/kv.rs`):

| Trait method | Fjall today | SlateDB |
|---|---|---|
| `get` | keyspace get | `Db::get` (block_on) |
| `query_prefix(prefix, after, limit)` | `query_prefix_iter`: skip keys `<= after` (exclusive), then take `limit` | Same exclusive `after`, same caller `limit`. `query_all` pages at `PAGE = 100`. Callers that today pass `usize::MAX` (`persist_pipeline_schema`) MUST page; do not require the impl to return an unbounded scan. |
| `commit(ops, fence)` | `check_fence` → `db.batch()` insert/remove → `batch.commit()` (not fsync) | `check_fence` → `WriteBatch` put/delete → `Db::write`. Do **not** await object durability here (matches fjall `commit` vs `flush_durable`). |
| `flush_durable` | `PersistMode::SyncAll` | `Db::flush` / `WriteHandle::await_durable` of outstanding writes |
| `pin` | `db.snapshot()` (`FjallPin`) | `Db::snapshot()` wrapped as `ManifoldStoreRead` |

`WalCatalogStore` stays `CatalogView`: `eval_ops` + `PutCond` run in process against `get`, then one `ManifoldStore::commit`. SlateDB does not interpret `CatalogKey` / `PutCond::SeqAdvance`.

`CatalogFence`: same in-process owner+epoch check as fjall. A second `Db::open` on the same prefix MUST fail closed (SlateDB writer epoch). Map that to `CatalogError::Fenced`. Do not add Store-family lease rows.

## 6. Open and identity

### 6.1 Writer

```text
SlateDbManifoldStore::open(object_store, prefix, fence) -> Result<Self, CatalogError>
```

- `object_store`: `object_store::ObjectStore` (S3, S3-compatible R2, filesystem, `InMemory` in tests)
- `prefix`: Store root, must not equal WAL prefix or lake warehouse
- On success, this process is the writer. Previous writer is fenced.

Local `writer.lock` under `DATA_DIR` is **not** sufficient for two hosts on one bucket. It MAY still exist as a same-host hint; object-store epoch is authority.

### 6.2 Reader

Replace “copy `fjall/` to temp and open” for this engine. Extra query processes open a **read-only** SlateDB view at the last flushed checkpoint / snapshot. They MUST NOT bump the writer epoch.

`pipeline_backend::open_wal_catalog_reader_for_config` already must not take `writer.lock`. Keep that; swap the impl behind the trait. Query/schema/compute extra readers share that factory (`store_open::open_configured_reader`); they MUST NOT hard-code `FjallReadStore::open` after this RFC.

### 6.3 Tests / DST / E2E

One suite (`assert_mfd_store_full` + `assert_mfd_store_durable`) is the SoT for every family use and failure (roundtrip, empty commit, mixed put+delete, atomic multi-family commit, stream_state cursor+measures, schema prefix pagination, pin + pin prefix, flush, stale fence, ConditionFailed leaves siblings unwritten, second writer, drop+reopen, extra reader, no `leases/`). It MUST run on:

- **memory** (in-process; skip durable reopen)
- **fjall** (local `DATA_DIR`)
- **slatedb** `InMemory` object store and **slatedb** `file://`

DST (`sqlrt::dst::store_backends`) calls that suite plus schema shred and config fail-closed (missing uri, dynamodb, S5 mix, S6 prefix clash).

Product E2E:

- **fjall** — existing File/Duckdb/copy/lake jobs (default store). No extra fjall store job.
- **memory** — none (not a product engine).
- **slatedb** — File→Duckdb with `file://` Store (PR smoke) and File→Duckdb with Store on R2 (`s3://manifold-e2e-sample-data-output/mfd-store/…`, prefix ≠ WAL `…/segments/`).

Memory Store remains the in-process DST default. SlateDB is not a substitute for `MemoryManifoldStore`.

## 7. Configuration

Extend `ManifoldStoreKind` (`src/helpers/wal_storage.rs`):

| YAML / parse | Engine |
|---|---|
| unset, `fjall`, leftover `sled` | `FjallManifoldStore` |
| `slatedb` | `SlateDbManifoldStore` |
| `dynamodb`, `cloud-tables`, … | fail closed (unchanged) |

When kind is `slatedb`, require a Store object location, for example:

```yaml
mfd:
  store:
    type: slatedb
    uri: s3://acme-mfd-store/tenants/acme/prod
    # optional endpoint/region/path_style for R2; secrets as today, not in git
```

That URI MAY use the same bucket as WAL / `SKIPPR_S3_BUCKET`. It MUST NOT equal `get_wal_s3_prefix` (`{tenant}/{workspace}/{pipeline}/segments/`), MUST NOT nest under it, MUST NOT be a parent of it, and MUST NOT equal the Iceberg warehouse URI. Fjall snapshot keys, leftover `…/metadata/`, and `…/dbt/` stay outside this prefix too.

Python: typed `SlateDbStore(uri=...)` next to `FjallStore()`. Stringly `store.type` in SDK is illegal. `mfd.pyi` exports the class. `Store` alias stays `FjallStore` (default).

`store_for_config` (`src/helpers/offsets.rs`) today **always** `FjallManifoldStore::open` on `{DATA_DIR}/manifold-store` and ignores `configured_mfd_store()` / `SKIPPR_STORE_TYPE`. This RFC is the cutover: switch on `ManifoldStoreKind`. `ManifoldStoreKind` today is a single variant (`Fjall`; leftover `sled` maps here; `dynamodb` parse fails). Add `SlateDb`. CLI `--store-type` already exists (`src/cli/mod.rs` ValueEnum); extend it. YAML `mfd.store.type: slatedb` plus required `uri`.

## 8. Durability and RFC 0001

```text
plugin frame
  → WAL payload durable (disk .seg or WAL bucket) → ACK
  → catalog task: CatalogView commit on SlateDbManifoldStore
  → flush_durable when a query pin or shutdown needs object-durable catalog
```

`commit` returning is enough for in-process overlay (today `remember_committed` is in-process). Object-durable catalog may trail (RFC 0001 L4/L11). A crash after ACK and before `await_durable` is Store lag; WAL scan rebuilds `catalog`/`offsets`. `stream_state` / `journal` still require this Store to have flushed if they must survive the crash — same as fjall today, with object-store as the log instead of `{DATA_DIR}/fjall`.

## 9. Interaction with other backends

| WAL | Store | Legal? |
|---|---|---|
| disk | fjall | Yes (today default) |
| s3 | fjall | Yes (today: payloads S3, KV local) |
| disk | slatedb | Yes (local `.seg`, object KV) |
| s3 | slatedb | Yes (hosted: both on object store, **different prefixes**) |
| * | memory | Tests/DST only |
| clustered | * | Invalid |
| * | dynamodb | Invalid |

Iceberg `WarehouseObjectStore::{File,S3,R2}` and `IcebergCatalogSpec::{Manifold (DynamoDb pointer), Glue, Filesystem}` stay dest/lake. SlateDB Store MUST NOT share the lake warehouse prefix. Dynamo Iceberg catalog is not Manifold Store.

Sled leftover `{DATA_DIR}/db`: still migrate into **fjall**, not into SlateDB. A slatedb `DATA_DIR` with leftover sled fail-closes (“migrate on fjall first”).

## 10. What this changes in the KV lock

Amend `docs/docs/maintainers/manifold-store-kv.md` in the **same change** as the impl (hard cutover of the lock text):

- Live trait impls: memory, fjall, **slatedb**.
- “Remote KV is out” keeps Dynamo / Cloud Tables / FDB out. SlateDB is listed as embedded object-LSM, not a remote table.
- “Ephemeral hosts without durable DATA_DIR” becomes: unsupported **for fjall**; **supported for slatedb** if the Store URI is durable object storage. WAL payloads still follow `WAL_STORAGE`.
- Extra readers: fjall still copies `fjall/`; slatedb uses the crate read path. Still one writer.
- Snapshots: `SKIPPR_S3_BUCKET` remains fjall snapshot dump, not SlateDB SoT. SlateDB recovery is reopen+replay against the Store prefix.
- DST: add slatedb fence/CAS/prefix/pin/reopen cells; keep fjall cells.

Public `docs/docs/configuration/manifold-store.md` ships in that same change (surgical): third backend, separate URI, still not Iceberg catalog.

## 11. Crate layout

Keep the impl in `crates/mfd-wal-catalog` (one crate owns Store). Depend on `slatedb` + `object_store`.

Always compiled, like fjall. No `store-slatedb` feature flag.

Reuse the engine’s S3 client construction where credentials already exist; do not a second ad-hoc AWS SDK stack. R2: same path-style/endpoint pattern as `WarehouseObjectStore::R2`, copied into one shared helper if that would otherwise duplicate — do not import lake config into Store.

## 12. Fencing and errors

| Event | Result |
|---|---|
| `commit` with `CatalogFence` ≠ open handle | `CatalogError::Fenced` (in-process, like fjall) |
| Second `Db::open` writer on the same prefix | Fail closed; old writer’s later `write`/`flush` fail |
| Object store unreachable on `flush_durable` | `CatalogError::Io`; catalog task retries; plugin ACK already done (S11) |
| Object store unreachable on writer `open` | Fail closed; do not open fjall instead |
| `PutCond` failure | Unchanged `ConditionFailed` / `VersionMustAdvance` from `eval_ops` **before** SlateDB write |

## 13. Auto-tune and bounds

Fixed in code (not env):

- max `query_prefix` `limit` honored as today (callers pass the bound)
- max write batch ops: unbounded like fjall catalog commits (lock removed Dynamo `TXN_MAX_OPS`)
- max key/value bytes: fail closed on a code ceiling if SlateDB/object-store requires one; do not silently truncate
- flush/compaction intervals: SlateDB defaults + engine auto-tune from load; no operator knobs

## 14. Implementation sketch

1. Failing tests first: conformance on `SlateDbManifoldStore` with `InMemory` object store; stale fence; second writer; pin isolation; reopen; prefix pagination; `leases/` empty.
2. `slatedb_kv.rs` next to `fjall_kv.rs` / `memory_kv.rs`.
3. `ManifoldStoreKind::SlateDb` + YAML/Python/CLI parse; `store_for_config` branch; fail-closed if fjall dir and slatedb URI both look live (no migrate).
4. Reader path for query processes.
5. DST + lock/doc/CHANGELOG in the same change.
6. Wire RFC 0001 catalog task to this impl when kind is slatedb — no second indexer KV.

## 15. Open implementation choices (not contracts)

1. **Exact SlateDB crate version** — pin in `Cargo.toml` when implementing; this RFC does not freeze 0.17.
2. **Read-only API name** — use whatever the pinned crate calls the non-fencing reader (`DbReader` / checkpoint open). Writer is `Db::open`.

Not open: sharing WAL and Store **prefixes** (same bucket is allowed); defaulting to slatedb; async trait; dual-write or migrate from fjall; sharding the Store; a `store-slatedb` feature flag; `file://` as a fourth store kind (S13).
