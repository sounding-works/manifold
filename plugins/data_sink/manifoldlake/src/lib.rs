use std::io;
use std::sync::Arc;

use iceberg::Catalog;
pub use mfd_iceberg_catalog::ManifoldLakeConfig;
use mfd_iceberg_catalog_dynamodb::DynamoDbCatalog;
pub use mfd_iceberg_writer::{IcebergWriter, IcebergWriterConfig};
use mfd_runtime_sdk::plugins::source_contract::SinkWritePolicySupport;

mfd_runtime_sdk::declare_sink_spec!(
    ManifoldLakeSinkSpec,
    mfd_runtime_sdk::plugins::cdc::sink_capabilities::SKIPPRLAKE,
    mfd_runtime_sdk::plugins::TransactionalTableCommit,
    alter = mfd_runtime_sdk::plugins::AlterSupport::Iceberg
);

/// The ManifoldLake data sink: the shared writer bound to this capability. Dest schema is this plugin.
pub type ManifoldLakeWriter = IcebergWriter<ManifoldLakeSinkSpec>;

const SKIPPRLAKE_WRITE_POLICIES: SinkWritePolicySupport = SinkWritePolicySupport {
    supports_merge_by_key: true,
    supports_replace_partition: true,
    supports_replace_table: true,
};

pub fn writer_config(cfg: &ManifoldLakeConfig) -> IcebergWriterConfig {
    IcebergWriterConfig {
        policies: SKIPPRLAKE_WRITE_POLICIES,
        table_namespace: cfg.table_namespace.clone(),
        location_root: cfg.location_root(),
    }
}

/// ManifoldLake catalog pointers live in DynamoDB.
pub async fn open_catalog(cfg: &ManifoldLakeConfig) -> io::Result<Arc<dyn Catalog>> {
    let catalog = DynamoDbCatalog::new(cfg)
        .await
        .map_err(|err| io::Error::other(err.to_string()))?;
    Ok(Arc::new(catalog))
}

/// Construct the writer for one plugin install.
pub async fn open_writer(
    cfg: &ManifoldLakeConfig,
    context: mfd_runtime_sdk::protocol::RuntimeExecutionContext,
    binding: mfd_runtime_sdk::protocol::RuntimeBinding,
    buffer_name: String,
) -> io::Result<ManifoldLakeWriter> {
    let catalog = open_catalog(cfg).await?;
    ManifoldLakeWriter::new(context, binding, buffer_name, catalog, writer_config(cfg)).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use mfd_iceberg_catalog::WarehouseObjectStore;

    #[test]
    fn writer_config_derives_location_root_from_warehouse_and_namespace() {
        let cfg = ManifoldLakeConfig {
            warehouse: "s3://lake/".into(),
            catalog_table: "cat".into(),
            region: None,
            object_store: WarehouseObjectStore::S3,
            table_namespace: "bronze".into(),
        };
        let writer = writer_config(&cfg);
        assert_eq!(writer.table_namespace, "bronze");
        assert_eq!(writer.location_root, "s3://lake/bronze");
    }

    fn region_metadata() -> mfd_runtime_sdk::discover::OutputMetadata {
        serde_json::from_value(serde_json::json!({
            "out_field_name": "",
            "determined_type": "record",
            "determined_type_values": "",
            "fields": {
                "region": {
                    "out_field_name": "region",
                    "determined_type": "string",
                    "determined_type_values": "",
                    "field_id": 7,
                    "schema_id": 1,
                    "lineage_id": "orders:region",
                    "nullable": true,
                    "default_value": null,
                    "fields": {}
                }
            }
        }))
        .unwrap()
    }

    fn runtime_context() -> mfd_runtime_sdk::protocol::RuntimeExecutionContext {
        mfd_runtime_sdk::protocol::RuntimeExecutionContext {
            pipeline_name: "p".into(),
            workspace_name: "w".into(),
            data_dir: "/tmp".into(),
            execution_mode: Default::default(),
            output_layout: Default::default(),
            inject_fields: std::collections::BTreeMap::new(),
            pipeline_type: Default::default(),
        }
    }

    #[tokio::test]
    async fn apply_alter_rename_keeps_field_id_in_memory_catalog() {
        use std::collections::HashMap;
        use std::sync::Arc;

        use iceberg::memory::{MemoryCatalogBuilder, MEMORY_CATALOG_WAREHOUSE};
        use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableIdent};
        use mfd_runtime_sdk::discover::schema_alter::{
            AlterColumn, AlterOrigin, CanonicalAlter, CommittedAlter, FlattenMode,
            MigrationDirection, MigrationId, OutputName,
        };
        use mfd_runtime_sdk::discover::ManifoldDataType;
        use mfd_runtime_sdk::plugins::{AlterSupport, DataSink};

        let catalog: Arc<dyn Catalog> = Arc::new(
            MemoryCatalogBuilder::default()
                .load(
                    "test",
                    HashMap::from([(
                        MEMORY_CATALOG_WAREHOUSE.to_string(),
                        "memory://warehouse-manifoldlake-alter".to_string(),
                    )]),
                )
                .await
                .unwrap(),
        );
        catalog
            .create_namespace(
                &NamespaceIdent::from_strs(["lake"]).unwrap(),
                HashMap::new(),
            )
            .await
            .unwrap();
        let cfg = ManifoldLakeConfig {
            warehouse: "memory://warehouse-manifoldlake-alter".into(),
            catalog_table: "cat".into(),
            region: None,
            object_store: WarehouseObjectStore::S3,
            table_namespace: "lake".into(),
        };
        let writer = ManifoldLakeWriter::new(
            runtime_context(),
            mfd_runtime_sdk::protocol::RuntimeBinding::Primary,
            "schema".into(),
            Arc::clone(&catalog),
            writer_config(&cfg),
        )
        .await
        .unwrap();
        assert_eq!(writer.alter_support(), AlterSupport::Iceberg);

        let metadata = region_metadata();
        writer
            .table_for_write("orders", 1, &metadata)
            .await
            .unwrap();
        let ident = TableIdent::from_strs(["lake", "orders"]).unwrap();
        let created = catalog.load_table(&ident).await.unwrap();
        let created_schema = created.metadata().current_schema();
        assert!(
            created_schema.field_by_name("_mfd_cdc_mutation").is_some(),
            "ManifoldLake publishes Iceberg CDC columns"
        );
        let field_id = created_schema.field_by_name("region").unwrap().id;
        writer
            .apply_alter(
                "orders",
                &metadata,
                &CommittedAlter {
                    origin: AlterOrigin {
                        migration: MigrationId::new("mig-1"),
                        direction: MigrationDirection::Up,
                    },
                    seq: 1,
                    alter: CanonicalAlter::Rename {
                        column: AlterColumn {
                            name: OutputName::parse_sql(FlattenMode::Nested, "region").unwrap(),
                            id: field_id,
                            ty: ManifoldDataType::String,
                        },
                        to_leaf: "region_code".into(),
                    },
                },
            )
            .await
            .unwrap();

        let loaded = catalog.load_table(&ident).await.unwrap();
        let schema = loaded.metadata().current_schema();
        assert_eq!(schema.field_by_name("region_code").unwrap().id, field_id);
        assert!(schema.field_by_name("region").is_none());
    }
}
