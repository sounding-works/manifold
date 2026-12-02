# Warehouse sinks (contract)

Normative locks for mfd warehouse families. Campaign notes: [warehouse-sinks-cutover.md](./warehouse-sinks-cutover.md). ManifoldLake dbt/REST is [manifoldlake-dbt-rest.md](./manifoldlake-dbt-rest.md).

The **data sink plugin key** selects the warehouse family. There is no `query_engine`.

| Plugin key | Writes | Read by |
|---|---|---|
| `ManifoldLake` | Iceberg on object storage; catalog pointers in DynamoDB | `mfd query` (Iceberg ∪ WAL), `mfd serve`, Spark/Trino via REST |
| `Athena` | Hive Parquet plus Glue | Athena only |
| `AthenaIceberg` | Iceberg on S3, Glue catalog | `mfd query` (Iceberg ∪ WAL), `mfd serve`, and Athena SQL |
| `Duckdb` | Iceberg on `file://`, metadata colocated with data | `mfd query` (Iceberg ∪ WAL), `mfd serve`, and DuckDB `iceberg_scan`. SDE does not model DuckDB. |

Configs using `Iceberg:` fail as an unknown plugin. Nested `catalog.type` is not a ManifoldLake field. Table location is `{warehouse}/{table_namespace}/{table_name}`. Each ManifoldLake sink owns a unique `(catalog_table, table_namespace)`.

`mfd query` resolves `QueryBackend { Iceberg(IcebergLake), WalOnly }` once at the edge. Iceberg sinks are ManifoldLake, AthenaIceberg, and Duckdb. Hive Athena, Snowflake, and other non-Iceberg sinks serve live WAL only. `IcebergLake` carries a serializable `IcebergCatalogSpec` (Manifold / Glue / filesystem). Catalogs open asynchronously at I/O sites, not on the sync edge.
