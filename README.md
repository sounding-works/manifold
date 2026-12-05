# Manifold

[![CI](https://github.com/sounding-works/manifold/actions/workflows/ci.yml/badge.svg)](https://github.com/sounding-works/manifold/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/sounding-works/manifold)](https://github.com/sounding-works/manifold/releases)
[![Docs](https://img.shields.io/badge/docs-manifold.soundingworks.uk-blue)](https://manifold.soundingworks.uk)
[![License](https://img.shields.io/badge/license-PolyForm%20Shield%201.0.0-lightgrey)](./LICENSE)

Skippr is now **Manifold**.

Manifold is real-time streaming and analytics: terabyte-scale CDC, stream SQL, realtime query, and Iceberg ingestion in **one Rust binary**. Built for data teams replacing Fivetran bills and JVM streaming clusters. It runs inside your network, stays seconds from the source, and scales to zero.

Install `mfd` (CLI) or `pip install mfd` (Python). Describe the pipeline once in `mfd.yml`. The same engine captures from OLTP databases (CDC), event streams, files, and SaaS APIs; lands atomic Apache Iceberg tables on Parquet in a bucket you control; and runs a strongly consistent `SELECT` over committed Iceberg snapshots unioned with live WAL rows. `STREAM` tails that same SQL. There is no monthly-active-row bill.

Storage is standard Iceberg and Parquet on `s3://`, Cloudflare R2, GCS, Azure, or `file:///`. Query live in Manifold, or read the same files from Athena, Snowflake, DuckDB, Databricks, Spark, Trino, PyIceberg, and notebooks. No second ETL copy. You are not stuck on AWS, Azure, Snowflake, or Cloudflare.

| **Any source** | | **One binary** | | **Open Iceberg** |
|:---|:---:|:---:|:---:|:---|
| OLTP (CDC)<br>Event streams<br>Files<br>SaaS APIs | → | In-stream schema, YAML/SQL/Python transforms, crash-safe WAL, Iceberg ∪ WAL SQL | → | Manifold live SQL<br>Athena, Snowflake, DuckDB<br>Databricks / Spark / Trino<br>PyIceberg / notebooks |

**[manifold.soundingworks.uk](https://manifold.soundingworks.uk)** · **[Install](https://manifold.soundingworks.uk/getting-started/install)** · **[MCP](https://manifold.soundingworks.uk/mcp/)** · **[Connectors](https://manifold.soundingworks.uk/connectors/)** · **[CLI](https://manifold.soundingworks.uk/cli/overview)** · **[Python](https://manifold.soundingworks.uk/python)** · **[Streamhouse](https://manifold.soundingworks.uk/concepts/datalake)**

---

## Architecture & Guarantees

```text
                ┌────────────────────────── mfd ──────────────────────────┐
  data source ──▶  transform & infer ──▶ commit to WAL ──▶ atomic sink commit ──▶ Iceberg / Warehouse
                │        │                     │                   │          │        │
                │        ▼                     ▼                   ▼          │        ▼
                │  in-stream schema     ManifoldStore         deadletter sink   │  Athena, Snowflake,
                │  evolution & DDL   (offsets & catalog)    (_dl_<pipeline>)  │  DuckDB, Spark, dbt
                └──────────────────────────────┬──────────────────────────────┘        │
                                               └───────────────┬───────────────────────┘
                                                               ▼
                                                  mfd query / Session.query()
                                               (Committed Iceberg ∪ Live In-Flight WAL)
```

- **Your VPC, on-prem, or air-gapped.** Data and credentials stay on compute you control. No SaaS extractor in the middle.
- **Zero vendor lock-in.** Iceberg on Parquet in *your* bucket (`ManifoldLake`, `AthenaIceberg`, `Duckdb`), or load `Snowflake`, `Bigquery`, `Postgres`, `Redshift`, `Databricks`, `Synapse`, `Clickhouse`, and `Motherduck`. Same files, any engine.
- **No monthly-active-row billing.** Move 100+ TB a month and run multi-billion-row backfills without a MAR invoice or a per-core license.
- **One binary, scale to zero.** Replace Debezium, Kafka Connect, and Flink JVM clusters with `mfd`. WAL on disk or S3 decouples capture from load so compute can stop and resume on the next sync.
- **Live SQL.** `mfd query` / `Session.query()` read committed Iceberg unioned with the live WAL in one `SELECT`. Filter, aggregate, `STREAM`, and checkpoint materialised views in the same engine. `mfd serve` exposes Iceberg REST and Arrow Flight SQL for Spark, Trino, DuckDB, and dbt.
- **In-stream schema and DDL.** `mfd discover` infers nested structs and arrays. During `mfd sync`, new fields land automatically; type clashes write sibling columns (`<field>_<type>`) instead of failing the pipeline. `ALTER TABLE` / `mfd migrate` rename, merge, widen, or drop columns without stopping ingest.
- **Crash-safe WAL.** Each batch is on the WAL before source offsets advance. After `kill -9`, the next `mfd sync` resumes. Exactly-once landing depends on the destination (see [exactly-once](https://manifold.soundingworks.uk/concepts/exactly-once)).
- **Contract-enforced landing.** Sources declare `append`, `merge_by_key`, `replace_partition`, or `replace_table`. If the sink cannot honour that, Manifold fails closed at startup.
- **YAML, CLI, and Python are the same engine.** `mfd.yml`, `mfd connect`, and `import mfd` merge into one config file.

**vs Fivetran:** no MAR bill, data stays in your VPC, stream processing and live SQL are in the same binary. **vs Debezium / Kafka Connect / Flink:** one Rust process, not a JVM cluster. **vs DuckDB:** DuckDB is excellent for a local `SELECT` on committed Iceberg; Manifold owns continuous ingest, schema evolution, and the live WAL path. **vs a cloud-locked lake:** you are not tied to AWS, Azure, Snowflake, or Cloudflare.

---

## Getting Started: From Install to Production

### 1. Install

Published builds target **macOS arm64** and **Linux x86_64**.

```bash
# CLI via Homebrew (macOS & Linux)
brew tap sounding-works/tap && brew install mfd

# CLI via install script (supports SKIPPR_INSTALL_DIR and pinned SKIPPR_VERSION=x.y.z)
curl -sL https://raw.githubusercontent.com/sounding-works/manifold/main/install.sh | sh

# Python SDK (Python 3.10+, ships with mypy --strict type stubs and pyarrow support)
pip install mfd "mfd[pandas]"
```

Verify the install:

```bash
mfd --version
python -c "import mfd; print(mfd.Session)"
```

> **On-demand connectors:** Connectors download on first use from `install.manifold.soundingworks.uk` into `~/.mfd/runtime_plugins` (override with `SKIPPR_RUNTIME_PLUGIN_DIR`). Pin a crate with `version: x.y.z` in `mfd.yml` if you need to.

If a code agent is writing the pipeline, point it at [Manifold MCP](https://manifold.soundingworks.uk/mcp/) (`https://mcp.manifold.soundingworks.uk/mcp`). It returns real `mfd connect` argv, connector flags, and recovery steps. It does not run `mfd` for you.

```json
{
  "mcpServers": {
    "mfd": {
      "url": "https://mcp.manifold.soundingworks.uk/mcp"
    }
  }
}
```

Manifold works out of the box with no account and no trial clock. Optional [Enterprise Jumpstart](https://manifold.soundingworks.uk/data-insights) from Manifold Data Ltd is founder-led deploy-and-handover if you want commercial backing. ELT into a warehouse is one path, not the whole product.

---

### 2. Configure & Ingest (Zero-Warehouse Local Start)

You do not need to provision a warehouse to ingest and query data. When a pipeline omits `data_sink`, Manifold commits batches to its local WAL and queries them directly in place.

Create a pipeline reading public sample JSON from S3 using the CLI, Python, or `mfd.yml`:

```bash
# CLI: writes mfd.yml in the current directory
mfd --workspace quickstart --storage-mode local connect data-source s3 \
  --pipeline bikehire \
  --name sample \
  --s3-bucket mfd-public-sample-data \
  --s3-prefix bike-hire
```

```python
# Python: identical mfd.yml output and in-process Session execution
import mfd
from mfd import Config, DataSourceS3, LocalStorage, Pipeline

cfg = Config().workspace("quickstart").storage(LocalStorage())
sample = cfg.data_source(
    "sample",
    DataSourceS3(s3_bucket="mfd-public-sample-data", s3_prefix="bike-hire"),
)
bikehire = cfg.pipeline("bikehire", Pipeline(data_source=sample))
cfg.save("mfd.yml")
```

```yaml
# mfd.yml produced by either command above
mfd:
  workspace: quickstart
  mfd_el_storage_mode: local

pipelines:
  bikehire:
    data_source: data_sources.sample

data_sources:
  sample:
    S3:
      s3_bucket: mfd-public-sample-data
      s3_prefix: bike-hire
```

Validate the configuration, infer the schema, ingest a pass, and query the WAL with SQL:

```bash
mfd doctor
mfd discover --pipeline bikehire
mfd sync --pipeline bikehire --once
mfd query --plain --sql "SELECT count(*) AS rides FROM bikehire"
```

- **`--once` vs. continuous sync:** `mfd sync --once` runs a single pass and exits (for cron, Airflow, Dagster, or CI). Without `--once`, `mfd sync` runs continuously, polling every `sync_frequency_seconds` (default `900`).
- **Secrets & `.env` resolution:** Secret fields reject plaintext values. Always use `${ENV_VAR}` in YAML/CLI (`--password '${POSTGRES_PASSWORD}'`) or `EnvRef("POSTGRES_PASSWORD")` in Python. Manifold resolves variables from `.env.local` (highest precedence), the shell environment, and `.env` next to `mfd.yml`.
- **Deadletters:** Attach a `deadletter_sink` (`deadletter_sinks.<name>`) to capture records that fail validation or type normalization without halting the batch. Inspect rejected payloads and error codes via SQL:
  ```bash
  mfd query --sql "SELECT id, namespace, failure_code, error FROM _dl_bikehire ORDER BY processed_time DESC LIMIT 20"
  ```

---

### 3. Schemas, In-Stream Evolution & Online Migrations

Manifold builds and maintains table schemas from your data automatically.

#### Inspect & Override Discovered Schemas

```bash
# Print human-readable columns and types
mfd schema --pipeline bikehire

# Export discovered per-namespace schema metadata as JSON
mfd metadata show --pipeline bikehire

# Override or pin a reviewed schema in CI (replaces the namespace's field list)
mfd metadata apply --pipeline bikehire --namespace bikehire \
  --schema-json '{"fields":[{"name":"ride_id","field_type":"long","nullable":false},{"name":"station","field_type":"string"}]}'
```

Set `SCHEMA_AUTO_APPROVE=false` (or `auto_approve: false` on the pipeline) if you want schema changes gated until manually reviewed.

#### Non-Breaking Type Drift & Online `ALTER TABLE`

During `mfd sync`:
- **New fields** are appended to the pipeline schema and destination table automatically.
- **Type conflicts** never fail the sync or drop data: if `price` was inferred as `double` and `"n/a"` arrives, Manifold creates a sibling column `price_string` and writes the value there.

On Iceberg destinations (`ManifoldLake`, `AthenaIceberg`, `Duckdb`) and table warehouses (`Snowflake`, `Postgres`, `Bigquery`, `Redshift`, `Motherduck`), you can fold same-type sibling columns back, rename a leaf, widen types, or drop columns **in-stream without stopping the pipeline**:

```bash
# Fold a same-type sibling column back into the target column
mfd query --sql "ALTER TABLE bikehire.rides MERGE COLUMN price_cents INTO price"

# Rename a column (TO is one identifier; a dotted TO fails closed)
mfd query --sql "ALTER TABLE bikehire.rides RENAME COLUMN region TO region_code"

# Widen an integer column to 64-bit BIGINT
mfd query --sql "ALTER TABLE bikehire.rides ALTER COLUMN trip_seconds TYPE BIGINT"

# Drop an unused column
mfd query --sql "ALTER TABLE bikehire.rides DROP COLUMN legacy_flag"
```

To manage DDL changes as idempotent, journaled files in `migrations/*.sql`, use `mfd migrate` or `mfd.Migration`:

```python
import mfd
from mfd import Config, Migration

Migration(
    "20261024_rename_region",
    up="ALTER TABLE bikehire.rides RENAME COLUMN region TO region_code;",
    down="ALTER TABLE bikehire.rides RENAME COLUMN region_code TO region;",
).write("migrations")

s = mfd.Session(Config.discover().get_pipeline("bikehire"))
s.migrate()
```

---

### 4. Operations & In-Stream Transforms

Configure `transform:` on any pipeline to route, reshape, partition, and sort records before they land:

```yaml
pipelines:
  events:
    data_source: data_sources.raw_stream
    data_sink: data_sinks.lake
    transform:
      record_field_path: data                       # Unwrap JSON array envelopes: {"page": 1, "data": [...]}
      namespace_fields: event_type                  # Split 1 stream into separate tables per event_type
      flatten_events: true                          # Flatten nested structs into dotted columns (user.id)
      inject_fields:                                # Stamp static metadata onto every record
        env: prod
      batch_partition_fields: country               # Hive partition folders (p_country=US/)
      partition_allowed_values: US,GB,DE            # Drop records outside allowed partition values
      batch_time_fields: created_at,ingested_at     # Timestamp column(s) for time partitioning
      batch_time_unit: day                          # Partition depth: year | month | day | hour | minute
      time_partition_prefix: p_                     # Prefix time folders (p_year=2026/p_month=10/p_day=24/)
      batch_order_fields: customer_id,created_at    # Sort rows inside Parquet files for min/max pruning

data_sources:
  raw_stream:
    S3:
      s3_bucket: acme-events
      s3_prefix: raw

data_sinks:
  lake:
    ManifoldLake:
      warehouse: s3://acme-iceberg-lake/warehouse/
      catalog_table: acme-mfd-lake-catalog
```

Same transform via Python:

```python
from mfd import BatchTimeUnit, Config, Pipeline, Transform

cfg = Config.load("mfd.yml")
cfg.pipeline(
    "events",
    Pipeline(
        data_source=cfg.get_data_source("raw_stream"),
        data_sink=cfg.get_data_sink("lake"),
        transform=Transform(
            record_field_path="data",
            namespace_fields="event_type",
            flatten_events=True,
            inject_fields={"env": "prod"},
            batch_partition_fields="country",
            partition_allowed_values="US,GB,DE",
            batch_time_fields="created_at,ingested_at",
            batch_time_unit=BatchTimeUnit.DAY,
            time_partition_prefix="p_",
            batch_order_fields="customer_id,created_at",
        ),
    ),
)
cfg.save()
```

> **Parquet row-group pruning (`batch_order_fields`):** When sort fields are configured, Manifold sorts rows inside each Parquet file and dynamically sizes row groups between 16 MiB and 64 MiB uncompressed based on row width and leading-column cardinality—allowing query engines to skip non-matching row groups via Parquet min/max statistics.

---

### 5. Querying Real-Time Data & Serving Open Iceberg

#### Land Open Iceberg Tables (`ManifoldLake`, `AthenaIceberg`, `Duckdb`)

Wire an Iceberg destination to land atomic snapshots in your object store or local disk:

```bash
mfd connect data-sink mfd-lake \
  --pipeline bikehire \
  --name lake \
  --warehouse 's3://my-iceberg-warehouse/' \
  --catalog-table my-iceberg-catalog \
  --region us-east-1 \
  --table-namespace bronze
```

#### Real-Time SQL Over Committed Iceberg + Live WAL

For Iceberg destinations, `mfd query` and `Session.query()` automatically union the committed Iceberg table with live rows still buffered in the WAL:

```bash
# Interactive SQL prompt
mfd query

# Analytical SQL over <pipeline>.<namespace>
mfd query --sql "SELECT station, count(*) AS rides FROM bikehire.rides GROUP BY station ORDER BY rides DESC LIMIT 10"

# Refresh query every 5s in the terminal while sync is running
mfd query --sql "SELECT count(*) FROM bikehire.rides" --watch 5

# JSON output for scripts and CI assertions
mfd query --plain --sql "SELECT count(*) AS rides FROM bikehire.rides" | jq -r '.rows[0][0]'

# Continuous streaming SQL over new records arriving in the WAL
mfd query --sql "STREAM * FROM bikehire.rides WHERE started_at > CURRENT_TIMESTAMP - INTERVAL '1' HOUR LIMIT 100"
```

In Python, `query()` and `df()` return `pyarrow.Table` objects directly:

```python
import mfd

s = mfd.Session(mfd.Config.discover().get_pipeline("bikehire"))
table = s.query("SELECT station, count(*) AS rides FROM bikehire.rides GROUP BY station")
print(table.to_pylist())

df = s.df("rides").to_pandas()  # requires mfd[pandas]
```

#### Expose Iceberg REST & Arrow Flight SQL (`mfd serve`)

To let **Spark, Trino, PyIceberg, DuckDB, or dbt** query your Streamhouse catalog directly, start `mfd serve`:

```bash
export SKIPPRLAKE_TOKEN="replace-with-a-long-random-token"

# Local loopback (Iceberg REST on :8181, read-only Flight SQL on :8815)
mfd serve --ready-file ready.json

# Network bind (non-loopback addresses require TLS)
mfd serve \
  --rest-bind 0.0.0.0:8181 \
  --flight-bind 0.0.0.0:8815 \
  --tls-cert /etc/mfd/tls/server.crt \
  --tls-key /etc/mfd/tls/server.key
```

---

### 6. Live Change Data Capture (CDC)

Manifold replicates inserts, updates, and explicit deletes from **PostgreSQL, MySQL, SQL Server, MongoDB, DynamoDB, and Kafka (Debezium)** so destination tables match the current state of your OLTP database.

| `cdc_mode` | Behavior |
|---|---|
| `snapshot` | Copies each selected table once; later runs skip already-loaded tables. |
| `snapshot_then_cdc` | Copies initial table state anchored to the replication coordinate, then streams inserts, updates, and deletes continuously. |
| `cdc_only` | Streams changes from the current log position forward without an initial copy. |

#### Example: PostgreSQL Logical Replication to `ManifoldLake`

Ensure your PostgreSQL instance has `wal_level = logical`, a role with `REPLICATION` and `SELECT` privileges, and a publication (`CREATE PUBLICATION mfd_publication FOR TABLE public.customers, public.orders;`). Then configure `type: cdc` and `business_key_columns`:

```yaml
mfd:
  workspace: commerce
  mfd_el_storage_mode: s3
  mfd_s3_bucket: acme-mfd-metadata

pipelines:
  orders_cdc:
    type: cdc
    data_source: data_sources.prod_pg
    data_sink: data_sinks.lake
    cdc:
      default:
        business_key_columns: [id]
      namespaces:
        postgres_orders:
          business_key_columns: [order_id]
        postgres_customers:
          business_key_columns: [customer_id]

data_sources:
  prod_pg:
    Postgres:
      host: db.internal
      port: 5432
      user: mfd_reader
      password: ${POSTGRES_PASSWORD}
      database: app
      tables: [customers, orders]
      cdc_mode: snapshot_then_cdc
      publication_name: mfd_publication
      replication_slot_name: mfd_orders_slot

data_sinks:
  lake:
    ManifoldLake:
      warehouse: s3://acme-iceberg-lake/commerce/
      catalog_table: acme-mfd-lake-catalog
      region: us-east-1
      table_namespace: replica

```

Equivalent configuration in Python:

```python
from mfd import (
    CdcNamespaceConfig,
    CdcPipelineConfig,
    Config,
    DataSinkManifoldLake,
    DataSourcePostgres,
    DataSourcePostgresSourceCdcMode,
    EnvRef,
    Pipeline,
    PipelineType,
    S3Storage,
)

cfg = (
    Config()
    .workspace("commerce")
    .storage(S3Storage("acme-mfd-metadata"))
)
prod_pg = cfg.data_source(
    "prod_pg",
    DataSourcePostgres(
        host="db.internal",
        user="mfd_reader",
        password=EnvRef("POSTGRES_PASSWORD"),
        database="app",
        tables=["customers", "orders"],
        cdc_mode=DataSourcePostgresSourceCdcMode.SNAPSHOTTHENCDC,
        publication_name="mfd_publication",
        replication_slot_name="mfd_orders_slot",
    ),
)
lake = cfg.data_sink(
    "lake",
    DataSinkManifoldLake(
        warehouse="s3://acme-iceberg-lake/commerce/",
        catalog_table="acme-mfd-lake-catalog",
        region="us-east-1",
        table_namespace="replica",
    ),
)
cfg.pipeline(
    "orders_cdc",
    Pipeline(
        data_source=prod_pg,
        data_sink=lake,
        type=PipelineType.CDC,
        cdc=CdcPipelineConfig(
            default=CdcNamespaceConfig(business_key_columns=["id"]),
            namespaces={
                "postgres_orders": CdcNamespaceConfig(business_key_columns=["order_id"]),
                "postgres_customers": CdcNamespaceConfig(business_key_columns=["customer_id"]),
            },
        ),
    ),
)
cfg.save("mfd.yml")
```

Run discovery and start streaming CDC changes:

```bash
export POSTGRES_PASSWORD="your-replication-password"
mfd discover --pipeline orders_cdc --log
mfd sync --pipeline orders_cdc --log
```

Manifold commits each transaction batch to the WAL before recording the PostgreSQL LSN in ManifoldStore, applies upserts and positional deletes to Iceberg, and resumes from the last committed LSN after any restart.

---

### 7. Operationalize in Production (Domain Configs, Storage, WAL & ManifoldStore)

Moving from a laptop to production requires no pipeline changes—only operational domain settings.

#### Workspaces (`mfd.workspace`)

Progress and schemas are keyed by `(mfd.workspace, pipeline_name)`:
- **Isolation & backfills:** Separate environments (`dev`, `staging`, `prod`) or domains with `workspace`. Renaming a workspace or pipeline starts a clean backfill from the beginning.
- **One writer:** One process writes the Manifold Store for a `DATA_DIR`. A second writer fail-closes. See [Manifold Store KV](docs/docs/maintainers/manifold-store-kv.md).

#### Metadata Storage, WAL Backends & ManifoldStore

| Layer | Setting | Options | Production Guidance |
|---|---|---|---|
| **Metadata Storage** | `mfd.mfd_el_storage_mode` / `MFD_EL_STORAGE_MODE` | `local` (`LocalStorage()`), `s3` (`S3Storage("bucket")`) | Where discovered schemas and HyperLogLog/histogram field stats live. Use `local` (under `DATA_DIR`) on laptops; use `s3` with `mfd_s3_bucket` in production. |
| **WAL Storage** | `WAL_STORAGE` / `--wal-storage` | `disk` *(default)*, `s3` | **`disk`**: local `DATA_DIR` (auto-pauses ingest if free space <5 GB or >90% full, resumes at 80%).<br>**`s3`**: writes WAL segments to `wal_s3_bucket` (`SKIPPR_WAL_S3_BUCKET`). `WAL_STORAGE=clustered` fails closed. |
| **ManifoldStore** | local KV on `DATA_DIR` | see lock | [manifold-store-kv.md](docs/docs/maintainers/manifold-store-kv.md) |
| **Slice Buffering** | `buffer_threshold_bytes` / `buffer_threshold_seconds` | Default `10485760` (10 MiB) / `60`s | Per-slice (namespace + partition + time bucket) memory flush limits before writing to the WAL. |

#### Warehouse Object Stores (`s3`, Cloudflare `r2`, Local `file`)

`ManifoldLake` and `AthenaIceberg` support standard AWS S3 (`type: s3`), S3-compatible object stores like Cloudflare R2 (`type: r2`), and local filesystems (`type: file` on `ManifoldLake` and `Duckdb` via `file:///abs/path`):

```yaml
data_sinks:
  r2_lake:
    ManifoldLake:
      warehouse: s3://acme-r2-lake/warehouse/
      catalog_table: acme-mfd-lake-catalog
      table_namespace: bronze
      object_store:
        type: r2
        endpoint: ${R2_S3_ENDPOINT}
        region: auto
        access_key_id: ${R2_ACCESS_KEY_ID}
        secret_access_key: ${R2_SECRET_ACCESS_KEY}
        path_style: true

```

#### Promoting One `mfd.yml` from Laptop to Stateless Container

Leave `store` and `wal_s3_bucket` unset in `mfd.yml` so environment variables control the runtime topology:

```bash
# Laptop: local WAL and Manifold Store in ./data
export POSTGRES_PASSWORD="dev-password"
mfd sync --pipeline orders --once

# S3 WAL payloads; Manifold Store stays on durable DATA_DIR (no remote store)
export POSTGRES_PASSWORD="prod-password"
export WAL_STORAGE=s3
export SKIPPR_WAL_S3_BUCKET=acme-mfd-wal
export DATA_DIR=/var/lib/mfd
mfd sync --pipeline orders --log
```

#### Proving Recovery with Chaos Mode

Set `SKIPPR_CHAOS_MODE=yes` (or `chaos_mode: true` on a pipeline) in staging to kill `mfd` with `SIGKILL` at random points (15–60s) during sync. Re-run the same `mfd sync` command to verify automatic WAL recovery and exact row counts.

---

## Connectors

Full configuration guides for every connector are in the [Connector Catalog](https://manifold.soundingworks.uk/connectors/).

| Role | Category | Connectors (`mfd.yml` Key) |
|---|---|---|
| **Sources** | Databases & CDC | `Postgres`, `Mysql`, `Mssql`, `Mongodb`, `Dynamodb`, `Clickhouse`, `Redshift`, `Motherduck`, `DeltaLake` |
| **Sources** | Streaming | `Kafka` (incl. Debezium), `Kinesis`, `Sqs`, `Sns`, `Eventbridge`, `Amqp`, `Mqtt`, `Websocket` |
| **Sources** | Files & Storage | `S3`, `Sftp`, `File` |
| **Sources** | Network & Telemetry | `Otlp` (Traces, Logs, Metrics), `HttpClient`, `HttpServer`, `Statsd`, `Socket`, `Pcap`, `Stdin` |
| **Sources** | SaaS, Ads & Finance | `Stripe`, `ShopifyAdmin`, `HubspotCrm`, `GoogleAnalytics` (GA4), `GoogleAds`, `GoogleSearchConsole`, `GooglePageSpeed`, `BingWebmasterTools`, `AppleSearchAds`, `MetaAds`, `MetaInstagramAds`, `LinkedInAds`, `XAds`, `AdrollAds`, `XeroAccounting`, `RevolutBusiness`, `SumUp` |
| **Destinations** | Open Iceberg *(Exactly-Once)* | `ManifoldLake`, `AthenaIceberg`, `Duckdb` |
| **Destinations** | Warehouses *(Exactly-Once)* | `Snowflake`, `Bigquery`, `Postgres`, `Redshift`, `Databricks`, `Synapse`, `Motherduck` |
| **Destinations** | Object Storage *(Overwrite-on-Retry)* | `Athena` (Hive Glue on the data plugin), `S3`, `Gcs`, `AzureBlob`, `Sftp`, `File` |
| **Destinations** | Other | `Clickhouse` *(At-least-once)*, `Amqp` *(At-least-once)*, `Stdout` *(Debug)* |

---

## CLI & SQL Reference

| Command | Purpose |
|---|---|
| `mfd connect <role> <kind>` | Merge a `data-source` or `data-sink` into `mfd.yml`. |
| `mfd doctor` | Validate `mfd.yml`, connector links, and `${ENV}` variables (`--output text\|json`). |
| `mfd discover --pipeline <p>` | Sample source records and infer schemas without writing to destinations. |
| `mfd schema --pipeline <p>` | Print discovered columns and types. |
| `mfd metadata show\|apply` | Inspect saved JSON schemas or apply a reviewed schema for a namespace. |
| `mfd migrate --pipeline <p>` | Apply `migrations/*.sql` `ALTER TABLE` batches in-stream. |
| `mfd sync [--pipeline <p>] [--once]` | Ingest from source, commit to WAL, and write to destination (`--output progress\|text\|json`). |
| `mfd query [--sql "<SQL>"]` | Run interactive or scripted (`--plain`, `--watch`) SQL and pipeline management commands. |
| `mfd df --pipeline <p>` | Output all rows of a pipeline or `--namespace` as JSON. |
| `mfd serve` | Expose Iceberg REST Catalog (`:8181`) and read-only Flight SQL (`:8815`). |
| `mfd sql-help` / `benchmark` | Print supported SQL extensions ([`sql-docs.md`](sql-docs.md)) or generate synthetic benchmark data. |

**Management SQL (`mfd query --sql "..."`):**

```sql
SHOW PIPELINE bikehire;                                            -- Pipeline status, namespaces, Manifold Store schema family
SHOW STATS FOR bikehire.rides;                                     -- HyperLogLog cardinality & histogram stats
SHOW CATALOG FOR bikehire.rides;                                   -- Catalog field definitions
SCHEMA DUMP bikehire TO 'schema.json';                             -- Export schema to JSON file
LOAD SCHEMA 'schema.json' INTO bikehire;                           -- Load schema from JSON file
ALTER TABLE bikehire.rides RENAME COLUMN region TO region_code;    -- Rename a leaf in-stream
ALTER TABLE bikehire.rides MERGE COLUMN price_cents INTO price;    -- Fold a same-type sibling into target
ALTER TABLE bikehire.rides ALTER COLUMN n TYPE BIGINT;             -- Promote column type in-stream
ALTER TABLE bikehire.rides DROP COLUMN legacy_field;               -- Drop column in-stream
DISABLE PIPELINE bikehire;                                         -- Freeze pipeline ingestion
ENABLE PIPELINE bikehire;                                          -- Resume pipeline ingestion
RESET PIPELINE bikehire;                                           -- Purge WAL & offsets to re-ingest from start
DROP PIPELINE bikehire;                                            -- Remove all schemas and local data for pipeline
```

---

## Build from Source

Requires the Rust toolchain pinned in `rust-toolchain.toml`, `protoc` (Protocol Buffers compiler), and OpenSSL development headers (`libssl-dev`).

```bash
cargo build
cargo test --workspace --lib --exclude mfd-python
./scripts/test-python.sh
cargo fmt --all -- --check
cargo clippy
```

Contributor guidance is in [AGENTS.md](AGENTS.md). SQL reference is in [sql-docs.md](sql-docs.md).

## License & Ecosystem

This repository is **source-available** under [PolyForm Shield 1.0.0](./LICENSE), not OSI open source.

Copyright **Paul Hudson**. **Sounding Works Ltd** has the sole right to commercially exploit this software.

- **Licensor Line of Business:** Manifold (https://manifold.soundingworks.uk)
- **Related:** [Manifold Documentation](https://manifold.soundingworks.uk) · [Sounding Works](https://soundingworks.uk)
