# RFC 0004: One plugin-to-sink path, by construction

- **Status:** Implemented
- **Date:** 2026-12-05
- **Scope:** CDC ingest through compact and sinks on `main`. Engine (`src/plugins/cdc.rs`, `src/ingest_work.rs`, `src/compute/stateless.rs`, `src/buffer/ingest_buffer.rs`, `src/sqlrt/cdc_reconcile.rs`, `src/sqlrt/wal_table.rs`, `src/processor/mod.rs`), `crates/mfd-cdc`, `crates/mfd-iceberg-writer`, `plugins/shared/cdc_encode.rs`, `plugins/shared/cdc_apply_core.rs`, warehouse CDC apply, [CDC one model](../docs/maintainers/cdc-one-model.md).
- **Amends:** [CDC one model](../docs/maintainers/cdc-one-model.md) — types, constructors, helper-column spelling, shard count, `Collapse` shape. Doc and code must match in the same change.
- **Depends on:** [RFC 0003](0003-legacy-code-removal.md) **C4** (one ingest encode path: delete `enqueue_legacy_record`). This RFC does not re-own that cut.
- **Does not implement** RFC 0001 (ACK ≠ Store, trailing catalog) or RFC 0002 (SlateDB). Trailing catalog vs ingest ACK stays 0001.

This RFC is a **hard cutover**. One data model, one write constructor, one read constructor, one winner test, one Arrow spelling of that event. MUST NOT keep a second decode of order/tie/mutation beside `CdcEvent`, a dead `collapse_event`, stringly `Vec<u8>` where the doc already names a newtype, or a dual event-time column lookup.

§2 is the pre-cutover audit of `main`. Locks in §4 and §5 are the surviving design.

## 1. Summary

Lock the live path as the only path:

**plugin → ingest batch → schema evolution + transforms → WAL commit → compaction → sink**

The CDC algebra on `main` is already mostly one authority (`WalRowMeta::new`, `cdc_stamped`, `mfd_cdc::beats`). Construction is not. Query, Iceberg compact, and warehouse apply materialize the same fields through **parallel encodings**. The maintainer doc describes newtypes and `Collapse::Upsert(CdcEvent)` that the compiler does not enforce.

Cut the forks so the doc types **are** the code types, and every consumer of a CDC row either holds `WalRowMeta` (write, no tie) or `CdcEvent` (read, tie assigned). Compact, query, and changelog sinks do not invent a third struct for the same bytes.

## 2. Motivation

Audit of `main` (2026-12-05) against [CDC one model](../docs/maintainers/cdc-one-model.md) and Tiger Style (illegal states unrepresentable, one authority per job):

1. **Winner rule is one.** `beats` / `collapse` / `winner_of_set` live in `crates/mfd-cdc`. Iceberg merge calls `beats`. Query reconcile calls `collapse`. SQL sinks encode `beats` as `sql_beats` (transcription, not a second rule). Plugins never call `from_wal`.
2. **Stamp is one.** `ingest_batch_id` is private on `WalRowMeta`. Only `WalPartMeta::cdc_stamped` writes it (`src/buffer/ingest_buffer.rs`).
3. **The type system still allows the discarded states.** `OrderToken` / `EventId` / `IngestBatchId` in the doc are `Vec<u8>` / `u64` in `src/plugins/cdc.rs`. Empty tokens are rejected at WAL write, not at construction.
4. **`CdcEvent` is not the live pipeline type.** `from_wal` is used on WAL scan (`wal_table.rs`) and PK-change (`processor/mod.rs`). Query reconcile is tested to **not** contain `CdcEvent::from_wal` or `collapse_event` (`cdc_reconcile.rs`). Iceberg `final_state_cdc_batches` reads UTF-8 changelog columns. Warehouse apply uses `CdcApplyBatch`.
5. **Three Arrow/SQL spellings** of the same sidecar: query `_mfd_cdc_*` (binary order, `u8` mutation); changelog `_mfd_mutation` / `_mfd_order_token` (UTF-8); Postgres stage `_mfd_cdc_order_token`.
6. **`collapse_event` is dead.** Defined in `cdc.rs`, no production caller. `Collapse` in code is `Upsert(StoredWinner)`; the doc still says `Upsert(CdcEvent)`.
7. **Doc shard count is wrong.** Code `ICEBERG_CDC_STATE_SHARDS = 64`. Doc says 256.
8. **Event-time filter dual-looks** `_mfd_event_time` / cleaned name via `trim_matches('_')` (`src/compute/stateless.rs`). That is a workaround, not a type.

Ingest formation (`enqueue_legacy_record`) is the same class of fork. **RFC 0003 C4 deletes it.** This RFC assumes that cut lands; it does not list that function again as a locked delete.

## 3. What already holds (do not fork)

Keep these. Implementation MUST NOT add a second stamper, a second `beats`, or a plugin-side `from_wal`.

| Piece | Authority today |
|---|---|
| Write constructor | `WalRowMeta::new` (+ `with_before`, `with_source_transaction_id`). Plugins only. |
| Batch id | `WalPartMeta::cdc_stamped` / `stamp_ingest_batch_id` (`pub(crate)`). Source never supplies it. |
| Update without `before` | `admit_wal_row` → `WalPartMetaError::UpdateMissingBefore`. No lake rebuild of the old key. |
| Winner test | `mfd_cdc::beats` only. `order.cmp` exists only inside that function. |
| Changelog | `plugins/shared/cdc_encode.rs`. Does **not** call `collapse`. |
| Iceberg dest field types | `merge_existing_iceberg_type`: primitive clash fail closed. MUST NOT reintroduce “keep committed type after snapshot” as a silent default. |
| Schema family | Shredded store. `metadata.json` import is RFC 0003 **C3**, not this RFC. |

## 4. Locked contracts

These are locked. Implementation must not re-open them.

| # | Lock |
|---|---|
| P1 | **One path.** Plugin `WalRowMeta` → ingest batch (Arrow + aligned CDC vec) → schema evolution and stateless transforms on that pair → WAL `cdc_stamped` → compact → sink (changelog encode **or** warehouse apply of `collapse` / `sql_beats`). WAL compact/processor: `from_wal` + `collapse`. Iceberg/query lake rows that carry P5: `decode_p5_sidecar` then `collapse` (P3 lossless P5 decode; Arrow has no ingest_batch_id). Lake files with no P5 columns are append (P10) and skip that decode. Query incumbents combine those lake winners with side-file `StoredWinner` (row vs tomb by lake key presence); the side file is persistence of `StoredWinner`, not a second Arrow schema. MUST NOT a second CDC meta type, a second winner test, or a compact path that ranks tokens without `beats`. |
| P2 | **Doc newtypes are code newtypes.** `EventId`, `OrderToken`, `IngestBatchId`, `SourceTransactionId` are distinct types (newtype over bytes / `u64`). Empty `OrderToken` is unrepresentable. Token width is checked at `WalPartMeta::cdc` (unchanged). `WalRowMeta.order_token` / `CdcEvent.order` / `StoredWinner.order` are `OrderToken`, not `Vec<u8>`. |
| P3 | **Two constructors only.** Write: `WalRowMeta::new`. Read/compact: `CdcEvent::from_wal`. Ingest MUST NOT call `from_wal`. Plugins MUST NOT call `from_wal`. A third “build StoredWinner from sidecar bytes” in query or Iceberg is illegal unless it is a lossless decode of the **one** Arrow spelling in P5 that round-trips `from_wal`. |
| P4 | **`collapse` is the only reduction.** `collapse_event` is **deleted**. MUST NOT keep a dead function beside `collapse`. `Collapse::Upsert` carries `StoredWinner` (`stored_winner()` from `from_wal`, or P5 `decode_p5_sidecar`). Processor PK-change keeps `before` on `WalRowMeta` / `CdcEvent`, not on `Collapse`. |
| P5 | **One Arrow spelling of `CdcEvent`.** Mutation, order token, tie `(seq, ordinal, row)` are one set of column names and one physical type each (lock in §5.1). Query sidecar, Iceberg changelog for dests with `can_manage_mfd_columns`, and SQL stage MUST use that set. Encode always emits `P5_COLUMNS`. Dests that cannot manage helper columns omit them from dest Iceberg schema; align drops those names rather than inventing a second spelling. Hex UTF-8 vs Binary is not two schemas — pick **one** physical type. `u8` vs `"insert"` string for mutation: pick **one** (`MutationKind` encode/decode in `mfd-cdc` or `cdc.rs`, not three `match`es). |
| P6 | **`sql_beats` is the SQL encoding of `beats`, not a second rule.** One generator in `mfd-cdc`. Exact-text lock of that generator; `beats_as_sql` evaluates those operators in Rust and MUST match `beats` on random `(OrderToken, Tie)` pairs. Warehouse `CdcApplyMutation::{Upsert, Delete}` remains an apply projection of `MutationKind`; it MUST be derived from `CdcEvent.mutation`, not a separately parsed string. |
| P7 | **Side-file shard count is 64.** `ICEBERG_CDC_STATE_SHARDS` is the only number. `cdc-one-model.md` says 64. MUST NOT 256 in docs. |
| P8 | **Transforms stay in lockstep with `WalRowMeta`.** `drop_invalid_event_times` / `apply_stateless` filter the CDC vec with the batch. Schema evolution (`publish_evolved_namespace`) runs on that ingest path before WAL carries the evolved Arrow. MUST NOT evolve dest schema from a second Arrow fingerprint that bypasses the pipeline schema family. |
| P9 | **One event-time field identity.** After identifier clean, YAML `batch_time_fields` and the Arrow column are the **same name**. Dual lookup (`trim_matches('_')` then retry) is deleted. Plugin emit and skipprd-clean (Manifold clean) MUST agree at the plugin/host boundary, not in the filter. |
| P10 | **Append stays outside CDC.** `WalPartKind::Append` has empty `rows`. Append Arrow at WAL write MUST NOT grow CDC helper columns. `from_wal` is not called on append. Query serving MAY attach the P5 columns with mutation `0` (`APPEND_MUTATION`, not a `MutationKind` code) and empty order bytes so one schema can union append and CDC; reconcile treats `0` as append and does not call `from_wal` / `decode_p5_sidecar` on those rows. |

Fail closed at WAL write and at schema type clash. MUST NOT silent rename, silent Keep-on-type-drift, or silent skip of a CDC row whose sidecar does not decode as `CdcEvent`.

## 5. Cut details

### 5.1 One helper-column spelling (P5)

Lock **one** of these; delete the others in the same change. Recommendation: the query sidecar names, binary order, typed mutation — Iceberg and SQL stage adopt them (UTF-8 hex decode is not a second identity).

| Field | Locked column | Locked Arrow / SQL type |
|---|---|---|
| Mutation | `_mfd_cdc_mutation` | `Int32` / `INTEGER` (`MutationKind` codes 1–4) |
| Order | `_mfd_cdc_order` | `Binary` / `BYTEA` (`OrderToken`) |
| Tie seq | `_mfd_cdc_seq` | `Int64` / `BIGINT` |
| Tie ordinal | `_mfd_cdc_ord` | `Int32` / `INTEGER` |
| Tie row | `_mfd_cdc_row` | `Int64` / `BIGINT` |

**Delete** as names: `_mfd_mutation`, `_mfd_order_token`, `_mfd_tie_seq`, `_mfd_tie_ordinal`, `_mfd_tie_row`, `_mfd_cdc_order_token` (Postgres stage). Rewrite `cdc_encode.rs`, Iceberg `final_state_cdc_batches`, `cdc_apply.rs` / `cdc_apply_core.rs` in the **same** change. Changelog still does not call `collapse` (P1).

Physical Arrow types (Iceberg-storeable, one spelling): mutation `Int32`, order `Binary`, seq/row `Int64`, ord `Int32`. SQL uses `INTEGER`/`BYTEA`/`BIGINT`. BigQuery has no INT32; `INT64` is that engine's `INTEGER` for every P5 integer column. ClickHouse ReplacingMergeTree `_mfd_version` / `_mfd_is_deleted` is dest-engine packing of tie + delete, not this Arrow spelling. `mfd_cdc::P5_COLUMNS` is the only Field/DDL list.

Query reconcile may keep decoding batches, but the decode MUST be `MutationKind::decode_p5_sidecar` then `collapse` (P3 lossless P5 decode of mutation/order/tie). Arrow sidecar has no `ingest_batch_id`; MUST NOT fake `from_wal` from those columns. The reconcile SoT test requires `decode_p5_sidecar`.

### 5.2 Newtypes (P2)

Put the newtypes next to `Tie` / `StoredWinner` in `crates/mfd-cdc` (or `cdc.rs` if WAL serde must own them — **one** crate, not both). `WalRowMeta` serde stays bytes on the part; the in-memory fields are newtypes. `ingest_batch_id: 0` on `WalRowMeta::new` stays “unstamped”; a distinct `Unstamped` / stamp-only constructor is better than a sentinel if it does not grow a second meta type. Do not leave `pub order: Vec<u8>` on `CdcEvent` once `OrderToken` exists.

### 5.3 `collapse_event` (P4)

**Deleted.** Compact/query are `from_wal` (WAL) or `decode_p5_sidecar` (lake) → `stored_winner` / sidecar `StoredWinner` → `collapse`. `Collapse::Upsert(StoredWinner)`. Tests forbid the `collapse_event` symbol.

### 5.4 Event-time (P9)

`event_time_column_index` takes the cleaned name only. `index_of` that name or fail. Plugin Dynamo/Postgres YAML and Arrow after identifier clean use the same identifier. Tests that encode `_mfd_event_time` vs `mfd_event_time` as two successful lookups are replaced by one-name tests.

Identifier clean itself (`helpers` trim underscores) stays one function. The filter does not re-implement it.

### 5.5 Shards (P7)

One line in `cdc-one-model.md`: 64, matching `mfd_cdc::ICEBERG_CDC_STATE_SHARDS`. No second constant.

### 5.6 Ingest formation

RFC 0003 **C4**. After C4, JSON sources become Arrow once at the plugin/host boundary; this RFC’s P8 (aligned CDC vec) applies to that single Arrow path only.

## 6. Non-goals

- Changing `beats` (greater token, or equal token and later tie).
- Expiring tombstones or capping the side file.
- Clustered WAL / second ingest writer (out; RFC 0001 L13).
- Putting schema or catalog commit on the plugin ACK path (RFC 0001).
- Replacing `sql_beats` with a warehouse UDF that calls Rust. Transcription is allowed under P6.
- Iceberg catalog products (Glue/REST/Dynamo dest catalogs).
- Re-opening RFC 0003 leftovers (`metadata.json`, sled, SEGF v3, `LegacySlice`).

## 7. Tests (TDD)

Red, then implement. No sleep, no live warehouse as unit correctness.

| Layer | Proof |
|---|---|
| Unit | `OrderToken` rejects empty. `WalRowMeta::new` cannot set `ingest_batch_id`. `from_wal` copies before / batch / source txn and sets `tie`. `admit_wal_row` on update without before. `beats` unchanged. Helper-column codec round-trip: `CdcEvent` → Arrow spelling → `CdcEvent`. |
| Functional | Processor PK change still two halves, same tie, derived insert event id. Stateless filter drops rows **and** CDC vec together. Event-time: one name hits; the other name fails. |
| DST | Existing CDC DST (`b_equal_tokens_tie_break_seq`, tombstone vs WAL upsert) still pass. Add: query reconcile module **contains** `from_wal` or the single decode helper (invert today’s forbid test). |
| Property | Random `(OrderToken, Tie)` pairs: `beats_as_sql` (operators of `sql_beats`) ⇔ `beats`. Exact `sql_beats` text lock. |
| E2E | Existing Postgres / MySQL / DynamoDB ManifoldLake CDC jobs. Column names in parquet/Iceberg are the P5 set only. |

## 8. Docs in the same change

- [CDC one model](../docs/maintainers/cdc-one-model.md): newtypes match `mfd-cdc` / `cdc.rs`; `Collapse` matches; shard **64**; helper columns are the P5 names; “query helper columns are the Arrow spelling of one `CdcEvent`” names those columns.
- CHANGELOG: leftover `_skippr_*` CDC column bullets that still describe live names become `_mfd_cdc_*` (or whatever P5 locked). Do not leave Skippr column names as if they were current.
- This RFC’s status → Implemented when the locks compile and the tests above are green.

## 9. Suggested split (same design, several PRs)

Hard cutover **per lock**, not a forever dual-write:

1. P7 + docs shard line (trivial, unblocks honesty).
2. P2 newtypes (compile errors drive call sites).
3. P5 one column spelling (encode + Iceberg + SQL stage + query).
4. P3/P4 `from_wal` / `collapse_event` live or deleted; invert reconcile tests.
5. P9 event-time one name.
6. P8 after RFC 0003 C4.

Do not ship P5 as “write both names for a release.”
