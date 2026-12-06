---
title: Manifold Store
description: Local KV for resume positions, WAL catalog, stream state, shredded schema, and the DDL journal. Default engine is fjall on DATA_DIR; slatedb is object-store KV when you set type explicitly.
---

# Manifold Store

Manifold Store is the local key-value store on the writer host. Payload bytes stay in WAL `.seg` files or S3 objects. The store is the authority for which segments are live, how far each source has got, what the pipeline schema is, which migrations have applied, and where keyed aggregates have reached.

There is no remote table that other nodes consult. One process writes the store. Fjall needs a durable `DATA_DIR`. SlateDB can keep catalog on object storage so the ingest host can be thrown away. DynamoDB is not Manifold Store. ManifoldLake may still use a DynamoDB *Iceberg catalog table* via destination config. Never set `mfd.store.type` to pick that catalog.

## What lives where

| Family | What it holds | Used by |
|---|---|---|
| `catalog` | Live WAL: segments, index, compaction, reclaim, sequence | Ingest, compact, [`mfd query`](/cli/query) pin |
| `offsets` | Source resume and CDC envelopes (rebuildable from catalog) | `mfd sync` |
| `schema` | Shredded pipeline metadata | Discover, evolution, [ALTER](/operations/alter) |
| `journal` | DDL migrate SQL journal (id + checksum + phase) and declared compute (`compute#workspace#pipeline`, keyed by compute name) | [`mfd migrate`](/cli/migrate), `ALTER TABLE` / `ALTER COMPUTE`, `transform.compute` |
| `stream_state` | Materialised aggregate checkpoint and WAL cursor in one transaction | [Materialised views](/concepts/materialised-views) |
| `store_meta` | Format version, leftover `sled` copy cursor, snapshot sequence | Open, recovery |

WAL payloads are **not** in the KV. Optional fjall store snapshots (`SKIPPR_S3_BUCKET`) are best-effort and must not fail ingest. Recovery opens the live engine log (fjall on disk, or SlateDB against the Store URI). It does not restore from a fjall snapshot dump.

## How the jobs use it

**Ingest and transforms.** Stateless compute (filter and derive) runs in memory, then Mfd commits the batch to the WAL catalog. Live resume is remembered in process. The `offsets` family is rebuilt from that catalog on start. The lake sees transformed rows.

**Materialised views.** After WAL commit, the processor updates `stream_state` in the same Manifold Store transaction as its cursor. Compact waits on that cursor. See [Materialised views](/concepts/materialised-views).

**Migrations.** `mfd migrate` and `mfd query --sql "ALTER TABLE …"` apply in-stream. The `journal` family records each file (or query checksum) so a retry is idempotent. Apply rewrites live WAL, applies destination DDL, then appends the ALTER log in `schema/`. See [mfd migrate](/cli/migrate).

**Realtime SQL.** `mfd query` pins a flushed snapshot of the store (`query_pin`) so SELECT can union Iceberg with the WAL slices that were live at that pin. A second process may **read** while ingest holds the writer. It must not take `writer.lock` or commit. See [Stream SQL](/concepts/stream-sql).

## Backend

The default engine is **fjall** under `{DATA_DIR}/manifold-store`. `type: slatedb` is the object-store engine; it needs `mfd.store.uri`. Leftover YAML `mfd.store.type=sled` maps to fjall. An on-disk `{DATA_DIR}/db` directory from that leftover engine is copied into fjall on start, then archived. A slatedb `DATA_DIR` with leftover sled fail-closes — migrate on fjall first. `mfd.store.type=dynamodb` fails closed.

One live engine per `DATA_DIR`. If `{DATA_DIR}/manifold-store/fjall` exists and type is `slatedb` (or a SlateDB prefix is already live and type is `fjall`), startup fail-closes. There is no migrate between fjall and slatedb in this release.

`file://` Store URIs are for laptops and tests. Production is S3 or R2. The Store URI may share the WAL **bucket**. It must not equal or nest with `{tenant}/{workspace}/{pipeline}/segments/`, and it must not share the Iceberg warehouse prefix.

Tests may use an in-memory store. That is not a production engine.

## Configure

Local default, no store block:

```yaml
mfd:
  # WAL stays on DATA_DIR; Manifold Store stays next to it
```

Leftover YAML `mfd.store.type: sled` maps to fjall. It is not a live engine choice.

S3 WAL plus local store (WAL payloads on S3, KV still on `DATA_DIR`):

::: code-group

```yaml [YAML]
mfd:
  wal_s3_bucket: acme-mfd-wal
  store:
    type: fjall
```

```bash [CLI]
export WAL_STORAGE=s3
export SKIPPR_WAL_S3_BUCKET=acme-mfd-wal
mfd sync --once --pipeline google_analytics
```

```python [Python]
from mfd import Config, FjallStore

cfg = Config.discover()
cfg.store(FjallStore())
cfg.save()
```

:::

Hosted Store on object storage (`type: slatedb` is required; default stays fjall):

::: code-group

```yaml [YAML]
mfd:
  wal_s3_bucket: acme-mfd-wal
  store:
    type: slatedb
    uri: s3://acme-mfd-store/tenants/acme/prod
```

```python [Python]
from mfd import Config, SlateDbStore

cfg = Config.discover()
cfg.store(SlateDbStore(uri="s3://acme-mfd-store/tenants/acme/prod"))
cfg.save()
```

:::

## After a crash

Open ignores optional fjall store snapshots and replays the live engine log. If a resume row is missing but the WAL still has the batch, the next run rebuilds progress from the WAL.

If both the WAL and the store are gone, the pipeline starts from the beginning of the source.

A second **writer** process against the same `DATA_DIR` fail-closes. Extra **reader** processes pin a flushed copy and query. They do not write.

## Settings

| Key | Values | Description |
|---|---|---|
| `mfd.store.type` / `SKIPPR_STORE_TYPE` / `--store-type` | `fjall` (default), `slatedb` | Local fjall, or SlateDB on object storage. Leftover `sled` maps to `fjall`. `dynamodb` is an error |
| `mfd.store.uri` | `s3://…` or `file://…` | Required when type is `slatedb`. `file://` is dev/test; production is S3/R2 |
| `WAL_STORAGE` | `disk`, `s3` | See [WAL and buffering](/configuration/buffering) |
| `SKIPPR_WAL_S3_BUCKET` | bucket | Dedicated WAL bucket when `WAL_STORAGE=s3` |
| `SKIPPR_S3_BUCKET` | bucket | Optional fjall store snapshots only |

## Next steps

- [WAL and buffering](/configuration/buffering)
- [Stream SQL](/concepts/stream-sql)
- [Materialised views](/concepts/materialised-views)
- [mfd migrate](/cli/migrate)
- [How Mfd works](/concepts/how-it-works)
- [ManifoldLake](/connectors/outputs/manifoldlake)
