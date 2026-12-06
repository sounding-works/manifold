# RFC 0003: Removal of leftover and dual-path code

- **Status:** Draft
- **Date:** 2026-12-05
- **Scope:** `main` as of this audit. Engine, catalog crate, Python stub, CLI, tests, `CHANGELOG.md`, `docs/docs/`.
- **Amends:** [Manifold Store KV](../docs/maintainers/manifold-store-kv.md) (sled alias / leftover `{DATA_DIR}/db` / `metadata.json` import), [configuration/mfd-yml.md](../docs/configuration/mfd-yml.md) (`store.name`, `type: sled`).
- **Does not implement** RFC 0001 (ACK/identity/coalesce) or RFC 0002 (SlateDB). Those are listed here only so this RFC does not re-own them.

This RFC is a **hard cutover**. If a leftover installer, decoder, YAML alias, or second ingest path still compiles, delete it in the same change as callers, tests, and docs. MUST NOT keep `legacy_`, `compat`, migrate-then-keep, feature flags for the old path, or `#[deprecated]` without removal.

## 1. Summary

The engine already deleted Dynamo / Cloud Tables / clustered WAL as *products*. What remains is a second layer of **install-time importers**, **silent YAML aliases**, **dual ingest**, and **misnamed / dead modules** that still compile. CHANGELOG and store docs still describe some of those as live.

Cut leftover **install** paths to fail-closed (operator deletes or re-discovers). Cut leftover **code** paths so only one design remains. Do not keep a migrate crate “in case someone still has `{DATA_DIR}/db`.”

## 2. Audit method

Grep and read of `manifold/` (not skipprd-web):

- `#[deprecated]` — **none**
- `legacy` / `compat` / `migrate` / `sled` / `metadata.json` / `SEGC` / `FORCE_LEGACY` / `offset_store` / `allow(dead_code)`
- Crate tree under `crates/`
- `CHANGELOG.md` claims vs `Offsets::init` / `store_for_config` / `wal_startup`

What follows is the inventory that **still compiles**, then the locked cuts.

## 3. What is leftover (inventory)

### 3.1 Sled: migrate crate vs reject at init (fork)

| Path | What it does today |
|---|---|
| `crates/mfd-wal-catalog/src/sled_migrate.rs` | `migrate_sled_db`: copy leftover `{DATA_DIR}/db` sled trees (`offsets`, `wal_catalog`, `stream_state`) into fjall, archive. Depends on crate `sled = "=0.34.4"` (`crates/mfd-wal-catalog/Cargo.toml` and workspace `Cargo.toml`). |
| `crates/mfd-wal-catalog/src/lib.rs` | Tests for that migrate. |
| `src/sqlrt/dst/store.rs` | Same migrate tests (duplicate of the crate tests). |
| `src/helpers/offsets.rs` `reject_leftover_sled_db` | **Production** `Offsets::init`: if `{DATA_DIR}/db` exists, **error** `"leftover db … is not migrated"`. Never calls `migrate_sled_db`. |
| `src/helpers/wal_storage.rs` `ManifoldStoreKind` | YAML / CLI / `FromStr`: `sled` **aliases to fjall**. `store_for_config` always opens `FjallManifoldStore` and **ignores** `mfd.store.type`. |
| `CHANGELOG.md` | Still says leftover `{DATA_DIR}/db` **migrates** without a sled write path. That is false on `main`. |

Two designs for the same leftover directory: migrate in a crate that production never calls, reject at store open. The alias keeps `type: sled` loadable forever.

### 3.2 WAL catalog import of pre-catalog files

`src/buffer/wal_startup.rs` always calls `import_if_needed` before hydrate.

`src/buffer/wal_catalog_import.rs` is explicitly “the only module that may name” `mutation.log`, snapshots, completion bitmaps, compaction JSON, `.seg.commit`. It:

- Reads **SEGC** commit headers (`COMMIT_MAGIC = b"SEGC"`)
- Imports completion bitmaps (`SCBL`)
- Imports compaction JSON
- Archives leftover under `segment_buffer/legacy-wal-archive/`
- Maps format-2 slice keys to `CatalogKey::LegacySlice`

`crates/mfd-wal-catalog/src/key.rs` still has `CatalogPrefix::LegacySlice` / `CatalogKey::LegacySlice`. `row.rs` still has `LegacySliceRow` and `CatalogRow::LegacySlice`.

After `FormatPhase::Clean`, import is a no-op. The decoder, archive helper, and `LegacySlice` variants still compile for every start.

### 3.3 `metadata.json` import

Shredded `schema` family is authority (`src/helpers/schema_store.rs`). Startup still:

- Fetches local and/or S3 `{tenant}/{workspace}/{pipeline}/metadata/metadata.json` (`ElStorageMode`)
- `import_metadata_json_if_needed` if `load_pipeline_schema` is empty
- Fail-closes if local and S3 checksums differ

`mfd.mfd_el_storage_mode` exists largely to pick that leftover file’s location. CHANGELOG still calls `metadata.json` import-only.

### 3.4 Dual ingest: Arrow vs `enqueue_legacy_record`

Live ingest in `src/ingest_work.rs`:

- Fast path builds Arrow (`use_exact_arrow`)
- Else JSON → `NormalizedRecord` → **`enqueue_legacy_record`**
- Gated by `FORCE_LEGACY_INGEST_FOR_BENCHMARK` (`src/metrics/ingest_profile.rs`), flipped by `src/ingest/benchmark_harness.rs`

That is a **second ingest path**, not an on-disk leftover. Benchmarks keep it alive.

### 3.5 COPY WAL codec 1 and SEGF v3

`src/buffer/segment_file.rs`:

- Writes **SEGF v4**
- Still **reads v3** (`SEGF_VERSION_V3`; `version == 3 \|\| version == 4`)
- Copy codec **1** is not replayed (`"copy WAL codec 1 is not replayed"`) — fail-closed, but the named leftover codec stays in the decoder

### 3.6 Leftover YAML / env that load or are ignored

| Item | Today |
|---|---|
| `mfd.store.type: sled` | Maps to fjall |
| `mfd.store.name` | Parsed, **ignored** (`ManifoldStore.name`) |
| `offset_store` / `offset_dynamodb_table` YAML | Rejected at load (tests in `configuration.rs`, `connect.rs`) |
| `SKIPPR_OFFSET_STORE` / `SKIPPR_OFFSET_DYNAMODB_TABLE` | Startup error |
| `SKIPPR_STORE_NAME` | Docs still mention it; **no Rust symbol** |
| Broken CHANGELOG link | `docs/docs/maintainers/skippr-store-kv.md` — file is `manifold-store-kv.md` |

### 3.7 Misnamed / dead modules

| Item | Today |
|---|---|
| `crates/mfd-lease` | Identity, paths, `DurableError`. Comment: “Writer leases … are not part of this crate.” Types `LeaseEpoch`, crate name leftover from clustered leases. |
| `src/sqlrt/dst/leases.rs` | Tests for **`apply_pending` migrate**, not leases. |
| `src/discover/mod.rs` | `#![allow(dead_code)]` on the whole module, plus more on types. Same pattern in `discover/filter_float.rs` and ~100 other `allow(dead_code)` sites. |
| `crates/mfd-runtime-sdk/src/source_compat.rs` | Name says compat; it is batch helpers + re-exports. |
| `crates/mfd-runtime-sdk/src/sink_compat.rs` | Re-export-only module. |
| `src/helpers/offsets.rs` | Comments still talk about sled alignment / `SLED_NAME = "db"`. |
| `OffsetStore` trait (`src/helpers/offset_store.rs`) | Overlay + `offsets` family. Name is the old product (`offset_store` YAML). Surviving type is Manifold Store families. |

### 3.8 Docs / changelog drift (not a second runtime)

`CHANGELOG.md` still says Skippr Store, `skippr.yml`, `skipprd`, `skippr.store`, Python `skippr`, and that leftover sled **migrates**. README and `docs/docs/` already say `mfd`, `mfd.yml`, Manifold Store. Python tests assert `DynamoDbStore` / `SledStore` / `CloudTablesStore` are **gone**.

### 3.9 Owned by RFC 0001 (do not cut here)

Do **not** treat these as this RFC’s delete list. They are live contracts 0001 replaces:

- `Helpers::random_str(16)` flush id (`ingest_buffer.rs`)
- `WAL_BYTES_PER_FILE` / `WAL_MAX_DELAY_SECONDS` live-buffer coalesce
- S3 `snapshot_body_key` date hive (`p_year=` / `p_month=` / `p_day=`)
- ACK waiting on `flushing_commit` / catalog
- `request_id == 0` instant `Ok(())`
- `OffsetKey` stuffing (`{partition}:{offset}`, Kinesis sequence in `partition`)
- `gc_orphan_payloads` vs trailing catalog (L11)

Hive keys on **lake parquet** (sinks, `partition_time.rs`) are destination layout, not WAL leftover.

### 3.10 Not leftover — do not delete

| Keep | Why |
|---|---|
| `crates/mfd-iceberg-catalog-dynamodb` / Glue / REST / fs | Dest Iceberg catalogs, not Manifold Store |
| `plugins/data_source/*` / `plugins/data_sink/*` | Live runtime plugins |
| `NoopOutputPlugin` | Test sink |
| `WalStorage` fail-closed on `clustered` / unknown | Already no variant; keep the error |
| Memory + fjall `ManifoldStore` | Live. SlateDB is RFC 0002, not a leftover |
| `METADATA` process overlay | Live ingest/query cache in front of the `schema` family — dual *cache*, not a discarded product. Out of this RFC unless a later cut makes Store the only reader |
| `ElStorageMode` | Live local vs S3 dispatch (`mfd.mfd_el_storage_mode`, adapters, CLI, Python). Not leftover import-only. Keep. |

## 4. Motivation

1. **Forks still compile.** Sled migrate vs reject. Arrow ingest vs `enqueue_legacy_record`. SEGF v3 reader beside v4 writer. `LegacySlice` beside current index keys.
2. **Silent aliases.** `type: sled` and `store.name` hide that fjall-without-name is the only store.
3. **Startup always pays import.** `wal_startup` and schema load still know `mutation.log`, SEGC, and `metadata.json`.
4. **Docs lie.** CHANGELOG says leftover `db` migrates; `Offsets::init` rejects it. `skippr-store-kv.md` is a dead link.
5. **Tiger Style / hard-cutover.** One type, one CLI, one catalog. A migrate module that production never calls is a second design.

## 5. Locked cuts

These are locked. Implementation must not re-open them.

| # | Lock |
|---|---|
| C1 | **No sled.** Delete `sled_migrate.rs`, the `sled` crate dependency, YAML/CLI/`FromStr` alias `sled` → fjall, `SLED_NAME` / sled comments. `mfd.store.type` is `fjall` only (RFC 0002 adds `slatedb` later as a real variant, not an alias). Leftover `{DATA_DIR}/db`: **fail closed** with a short operator message (delete the directory or restore from a fjall snapshot). MUST NOT call migrate from production. |
| C2 | **No WAL file-catalog import.** Delete `wal_catalog_import.rs` import of `mutation.log`, snapshots, SEGC `.seg.commit`, SCBL bitmaps, compaction JSON, and `legacy-wal-archive`. `wal_startup` hydrates from Manifold Store catalog only. If leftover files exist (`mutation.log`, `*.seg.commit`, `completions/`, pre-catalog `durable/`, `legacy-wal-archive`), **fail closed**. Delete `CatalogKey::LegacySlice`, `CatalogPrefix::LegacySlice`, `LegacySliceRow`, and the `CatalogRow::LegacySlice` *name*. A leftover `wal#slice#` key in fjall is **fail closed** at a KV prefix probe (operator: wipe store / re-ingest), not a decode-and-rewrite. `CatalogRow` keeps a reserved unused discriminant at index 2 so Compaction/Control/Seq/Format stay at 3+; observing that discriminant is an error, never a slice row. |
| C3 | **No `metadata.json` import.** Schema authority is the shredded `schema` family only. Delete `import_metadata_json_if_needed` and startup fetch of local/S3 `metadata/metadata.json`. If that object or file exists and the schema family is empty, **fail closed**. If the schema family is present, leftover `metadata.json` is ignored and MAY be deleted by the operator; the engine MUST NOT import it. **`ElStorageMode` stays:** it is live local vs S3 dispatch for WAL/lake (`get_storage_mode`, adapters, CLI, Python), not leftover import-only. |
| C4 | **One ingest encode path.** Delete `enqueue_legacy_record`, `FORCE_LEGACY_INGEST_FOR_BENCHMARK`, and the benchmark switch. Ingest builds Arrow (today’s exact path). JSON-only sources convert to Arrow **once** at the plugin/host boundary, not via a parked JSON enqueue. Slow-ingest evolution stays one worker; it MUST NOT keep a second row encoder. |
| C5 | **One SEGF version on the read path.** Writer stays v4. Reader accepts **v4 only**. v3 bytes fail closed (`unsupported SEGF version`). Copy codec: accept **codec 2** only; unknown (including 1) fail closed without a named “codec 1 leftover” branch. |
| C6 | **No ignored store YAML.** Delete `ManifoldStore.name`. Unknown field `name` is a load error (`deny_unknown_fields` already on the struct once `name` is gone). `mfd.store.type` must match what `store_for_config` opens (today: always fjall; YAML type is dead dispatch — either honor it or drop the field until 0002). This RFC: keep `type: fjall` as the only value; `store_for_config` opens fjall. |
| C7 | **Reject-only tombstones stay reject-only, then drop the special cases when tests prove unknown keys already fail.** `offset_store` / `offset_dynamodb_table` / `SKIPPR_OFFSET_STORE` / `SKIPPR_OFFSET_DYNAMODB_TABLE` are already errors. After C1–C6, do not add new named reject lists for removed products. Unknown YAML keys already fail. Named tests that only exist to mention Dynamo table keys MAY fold into generic unknown-key tests. |
| C8 | **Rename leftover names in the same change** (not adapters): `mfd-lease` → `mfd-identity` (paths + `PipelineKey` + `SegmentId` + `DurableError`). `LeaseEpoch` → `CatalogEpoch`. `src/sqlrt/dst/leases.rs` → `dst/apply_pending.rs`. `OffsetStore` trait → `ResumeOverlay` (in-process overlay + `offsets` family; not a second KV). `source_compat.rs` / `sink_compat.rs`: merge re-exports into `mfd-runtime-sdk` `lib.rs`; delete the modules. |
| C9 | **No module-wide `#![allow(dead_code)]`.** `discover/mod.rs` (and `filter_float.rs`): wire unused types into the live discover/schema path or delete them **in the same change**. Remaining function-level `allow(dead_code)` is a punch list in §8; each item is delete or use, not a new allow. |
| C10 | **Docs match the code in the same change.** CHANGELOG: leftover `db` is rejected, not migrated; product names are Manifold / `mfd` / `mfd.yml` / Manifold Store. Fix the dead `skippr-store-kv.md` link. `docs/docs/configuration/mfd-yml.md`: no `store.name`, no `type: sled`. Maintainer store doc: no migrate paragraph. |

Fail-closed messages are **short and operator-facing** (path + “not supported; delete or re-discover”). MUST NOT print migrate steps.

## 6. Cut details

### 6.1 C1 — Sled

**Delete**

- `crates/mfd-wal-catalog/src/sled_migrate.rs`
- `sled` from `crates/mfd-wal-catalog/Cargo.toml` and workspace `Cargo.toml`
- Tests in `crates/mfd-wal-catalog/src/lib.rs` and `src/sqlrt/dst/store.rs` that call `migrate_sled_db`
- `#[serde(alias = "sled")]`, clap alias, `FromStr` `"sled"`
- `SLED_NAME`, sled alignment comments in `offsets.rs`

**Keep / change**

- `reject_leftover_sled_db` (or equivalent) at `Offsets::init` / store open
- Tests: `{DATA_DIR}/db` exists → error; absent → fjall opens
- `wal_storage.rs` tests that `type: sled` parses as fjall → **invert**: `type: sled` is `InvalidManifoldStore`

**Docs:** CHANGELOG bullet that claims migrate; `manifold-store-kv.md` leftover-db sentence.

### 6.2 C2 — WAL import and LegacySlice

**Delete**

- Import body of `wal_catalog_import.rs` (SEGC parse, bitmap, compaction JSON, `archive_legacy_files`, `import_owned_pairs`, S3 import)
- Tests in that file that admit owned pairs / archive mutation.log
- `LegacySlice*` in `key.rs` / `row.rs` / encode-decode tests

**Keep / change**

- `gc_orphan_payloads` stays until RFC 0001 L11 (different bug). This RFC MUST NOT expand GC to “not in catalog ⇒ delete” while 0001 is draft.
- `wal_startup`: `hydrate_from_catalog` + `republish_all` + optional GC. **No** `import_if_needed`.
- Startup probe: if `mutation.log`, `*.seg.commit`, or `legacy-wal-archive` is present, return `DurableError` / protocol mismatch.
- Catalog decode: prefix `wal#slice#` → error, not `LegacySlice`.
- Startup KV probe: `ManifoldStore::query_prefix` on `catalog/wal#slice#` → error if any key exists.
- `CatalogRow` discriminant 2 stays reserved (never written; decode is an error) so live Compaction+ discriminants do not shift.

**Operator:** installs that never ran a catalog-format start cannot boot this cut. That is the cutover. There is no dual-read.

### 6.3 C3 — metadata.json

**Delete**

- `import_metadata_json_if_needed` and its tests in `schema_store.rs`
- Fetch/import block in `configuration.rs` (~local + S3 metadata.json)
- `ElStorageMode` **stays** (live local vs S3). Do not delete.

**Keep**

- `load_pipeline_schema` / `persist_pipeline_schema` (schema family)
- Iceberg `{version}-{uuid}.metadata.json` in dest catalogs (different file)

**Fail closed** when schema family empty **and** leftover `metadata.json` exists (so operators are not silently schemaless).

### 6.4 C4 — ingest encode

**Delete**

- `enqueue_legacy_record` and the JSON `NormalizedRecord` WAL enqueue
- `FORCE_LEGACY_INGEST_FOR_BENCHMARK` / `set_force_legacy_ingest_for_benchmark`
- Benchmark `force_legacy` parameter

**Keep**

- Exact Arrow path. **One dest schema:** `published_output_metadata` → `convert_mfd_to_arrow` (cached as `ARROW_SCHEMA`). Exact Arrow plans from that published dest; WAL RecordBatch schema **is** that Arrow schema; compact `project_batch`s onto it. `PipelineMetadata::output` is the alter fold that published dest already uses — MUST NOT flatten `output()` a second time into a parallel Metadata map. JSON flatten still reads the nested `output()` tree (`out_field_name` after flatten, else `source_field_name`). Unknown JSON keys miss on the first pass (evolution) and are ignored after the dest fold is current (DROP leftovers). Do not restore `enqueue_legacy_record`.
- Fast ingest coerce (`fast_path_ingest` / published sibling dest). Exact Arrow miss → fast coerce → Exact Arrow retry. Fast miss → slow evolution → Exact Arrow retry on the evolved JSON. Fast ingest is not a second WAL encoder.
- Iceberg `mfd.wal-slices`, `WalSliceRef`, and compaction slice id are `(segment_id, ordinal)`. Payload `start`/`len`/`path` are catalog layout; `replace_payload` already requires ordinals unchanged. ALTER rewrite MUST NOT mint a second slice identity.
- Slow-ingest worker + `EVOLUTION_LOCKS` (schema evolution, not a second encoder)
- Deadletter records on evolution failure

Benchmarks compare one path. If a JSON source cannot produce Arrow, that is a plugin bug, not a core legacy encoder.

### 6.5 C5 — SEGF / copy codec

In `segment_file.rs`: drop `SEGF_VERSION_V3` and the v3 write test. Version match is `== VERSION` (4). Copy payload: codec `2` only; `1` and others share one `unsupported copy WAL codec` error.

Existing v3 `.seg` files fail closed. Compaction/query will not replay them. Operator: dest already compacted, or re-ingest.

### 6.6 C6 — store YAML

`ManifoldStore` after cut:

```yaml
store:
  type: fjall
```

No `name`. `type: sled` / omitted alias is invalid. `store_for_config` opens fjall at `mfd_store_dir()`. RFC 0002 adds `type: slatedb` as a **new** variant in that same enum — not a leftover alias.

### 6.7 C8 — names

Preferred (simplest that leaves one crate per job):

| Today | Cut |
|---|---|
| `mfd-lease` | Rename to `mfd-identity` (paths + `PipelineKey` + `SegmentId` + `DurableError`). Do not keep the word `lease` in crate or type names. |
| `LeaseEpoch` | `CatalogEpoch` (catalog fence generation) |
| `dst/leases.rs` | `dst/apply_pending.rs` |
| `OffsetStore` | Keep the overlay trait only if it is not a second KV. If every method is `ManifoldStore` + in-process map, flatten and delete the trait. |
| `*_compat.rs` in runtime-sdk | Merge re-exports into `lib.rs`; delete the modules |

### 6.8 C9 — dead_code punch list (discover)

`src/discover/mod.rs` is ~4.6k lines with a crate-level allow. This RFC requires a **pass that compiles without that allow**. Unused date-format / filter / stats helpers: delete. Anything discover still uses: drop the allow. Do not split a `discover_legacy` module.

## 7. Sequencing

Independent of RFC 0001/0002 unless noted.

| Order | Cut | Notes |
|---|---|---|
| 1 | C1 sled | No product dependency. Docs lie today. |
| 2 | C6 store YAML + C10 changelog/docs | Same PR as C1 is fine. |
| 3 | C3 metadata.json | Schema family is already authority. |
| 4 | C5 SEGF v3 / codec 1 | Small decoder change. |
| 5 | C2 WAL import + LegacySlice | After C1; largest fail-closed for old DATA_DIR. |
| 6 | C8 rename | Compile-error rename; do not mix with C2 behavior. |
| 7 | C4 dual ingest | Behavior change for JSON sources; own PR. |
| 8 | C9 discover dead_code | Own PR; easy to thrash. |
| 9 | C7 tombstone trim | Last; only when unknown-key tests cover it. |

MUST NOT land SlateDB (0002) behind a `sled` alias. MUST NOT keep WAL import “until 0001 recovery scan exists” — 0001 rebuilds from **payloads**, not `mutation.log`.

Same-change rule: each numbered cut is one PR (or one PR for 1+2) that deletes code, updates tests, and updates the docs in §6.

## 8. Tests (normative)

Failing tests first (`tdd`). For each cut:

| Cut | Must fail before delete | Must pass after |
|---|---|---|
| C1 | `type: sled` still parses; `migrate_sled_db` still in crate | `type: sled` load error; `{DATA_DIR}/db` present → init error; `cargo tree -p mfd-wal-catalog` has no `sled` |
| C2 | Import tests still compile | Those tests **gone**; leftover `mutation.log` fixture → startup error; `wal#slice#` decode error |
| C3 | Import still fills schema family from JSON | Fixture with only `metadata.json` → error; schema family load unchanged |
| C4 | Benchmark can force legacy | `FORCE_LEGACY` symbol gone; ingest tests Arrow-only |
| C5 | v3 fixture still decodes | v3 fixture → unsupported version |
| C6 | `store.name` in YAML loads | unknown field `name` |
| C8 | — | `mfd-lease` / `dst/leases.rs` paths gone; workspace builds |
| C9 | `#![allow(dead_code)]` on `discover/mod.rs` | File compiles without it |
| C10 | grep CHANGELOG `migrates` / `skippr-store-kv.md` | No hits |

`cargo test -p mfd-wal-catalog`, `cargo test -p mfd --lib` for touched modules, `cargo check --all-features`.

## 9. Operator impact

| Leftover on disk / object store | After this RFC |
|---|---|
| `{DATA_DIR}/db` (sled) | Engine refuses to start |
| `mutation.log`, `.seg.commit`, completion bitmaps | Engine refuses to start |
| `wal#slice#` keys in fjall | Engine refuses to start / decode |
| `metadata.json` only (empty schema family) | Engine refuses to start |
| SEGF v3 segments still in `segs/` | Replay / compact of those files fails |
| `mfd.yml` `store.type: sled` or `store.name:` | Config load error |
| Already on fjall + SEGF v4 + schema family + `FormatPhase::Clean` | No change |

There is **no** in-engine migrate in this cut. Operators on leftover installs start a **previous** binary once to import, or wipe `DATA_DIR` / WAL prefix and re-sync. Document that one sentence in maintainer docs — not a migrate module.

## 10. Out of scope

- RFC 0001 locks L1–L14 (ACK, SegmentId, coalesce, OffsetCursor, GC, date hive on WAL keys)
- RFC 0002 SlateDB
- Renaming `SKIPPR_*` environment variables (`SKIPPR_S3_BUCKET`, `SKIPPR_WAL_S3_BUCKET`, `SKIPPR_STORE_TYPE`, `SKIPPR_RUNTIME_PLUGIN_DIR`) — operator-facing; separate naming RFC if desired
- Iceberg dest catalogs (Dynamo/Glue/REST)
- Process-global `METADATA` overlay vs schema family (live cache)
- Hive partitions on **sink** parquet
- Public `docs/docs/` product tutorials beyond the store/YAML bullets this RFC breaks

## 11. Success

- `rg sled` in `crates/` and `src/` is comments/tests for **reject**, not a crate or alias
- `rg LegacySlice`, `SEGC`, `enqueue_legacy_record`, `import_metadata_json`, `FORCE_LEGACY_INGEST` — no hits
- `mfd-lease` crate name gone
- `discover/mod.rs` has no module-level `allow(dead_code)`
- CHANGELOG and `manifold-store-kv.md` describe reject, not migrate
- One ingest encoder, one SEGF version on read, one store kind on `main` (`fjall`)
