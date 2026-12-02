//! Open Iceberg catalogs from serialized [`IcebergCatalogSpec`] identity.

use std::sync::Arc;

use super::iceberg_lake::IcebergCatalogSpec;

async fn open_mfd_catalog_backend(
    backend: mfd_iceberg_catalog::ManifoldCatalogBackend,
    cfg: &mfd_iceberg_catalog::ManifoldLakeConfig,
) -> Result<Arc<dyn iceberg::Catalog>, String> {
    match backend {
        mfd_iceberg_catalog::ManifoldCatalogBackend::DynamoDb => {
            #[cfg(feature = "iceberg-catalog-dynamodb")]
            {
                let catalog = mfd_iceberg_catalog_dynamodb::DynamoDbCatalog::new(cfg)
                    .await
                    .map_err(|err| err.to_string())?;
                Ok(Arc::new(catalog))
            }
            #[cfg(not(feature = "iceberg-catalog-dynamodb"))]
            {
                let _ = cfg;
                Err("ManifoldLake catalog requires --features iceberg-catalog-dynamodb".into())
            }
        }
    }
}

pub async fn open_iceberg_catalog(
    spec: &IcebergCatalogSpec,
) -> Result<Arc<dyn iceberg::Catalog>, String> {
    open_iceberg_catalog_spec(spec).await
}

async fn open_iceberg_catalog_spec(
    spec: &IcebergCatalogSpec,
) -> Result<Arc<dyn iceberg::Catalog>, String> {
    match spec {
        IcebergCatalogSpec::Manifold(open) => {
            open_mfd_catalog_backend(open.backend, &open.lake).await
        }
        IcebergCatalogSpec::Glue(cfg) => {
            mfd_iceberg_catalog_glue::open(&mfd_iceberg_catalog_glue::GlueOpen {
                warehouse: cfg.warehouse.clone(),
                region: cfg.region.clone(),
                catalog_id: cfg.catalog_id.clone(),
                object_store: cfg.object_store.clone(),
            })
            .await
        }
        IcebergCatalogSpec::Filesystem(cfg) => {
            mfd_iceberg_catalog::validate_file_warehouse(&cfg.warehouse, &cfg.table_namespace)?;
            let file_io = iceberg::io::FileIO::new_with_fs();
            let catalog = mfd_iceberg_catalog_fs::FsCatalog::new(cfg.warehouse.clone(), file_io)
                .map_err(|err| err.to_string())?;
            Ok(Arc::new(catalog))
        }
    }
}

pub async fn reopen_iceberg_catalog(
    catalog_json: &str,
) -> Result<Arc<dyn iceberg::Catalog>, String> {
    let spec: IcebergCatalogSpec =
        serde_json::from_str(catalog_json).map_err(|err| err.to_string())?;
    open_iceberg_catalog_spec(&spec).await
}

#[cfg(test)]
mod tests {
    #[test]
    fn mfd_catalog_open_is_dynamodb_from_serialized_identity() {
        let catalog = include_str!("iceberg_catalog.rs");
        assert!(
            !catalog.contains(concat!("pub async fn ", "open_mfd_catalog")),
            "Manifold catalog identity is ManifoldLakeOpen.backend; Config must not select the backend at query/serve open"
        );
        assert!(
            catalog.contains("open_iceberg_catalog_spec"),
            "query/serve catalog open must not depend on process Config for Iceberg identity"
        );
        assert!(
            !catalog.contains(concat!("open_iceberg_catalog(&", "Config::new()")),
            "QueryRuntime reload must reopen from IcebergCatalogSpec, not Config::new()"
        );
        let host = include_str!("../runtime_plugins/host.rs");
        assert!(
            host.contains("SKIPPR_STORE_TYPE"),
            "runtime plugin spawn must inject SKIPPR_STORE_TYPE"
        );
        assert!(
            host.contains("mfd_store_type_value"),
            "runtime plugin spawn must inject the host-resolved ManifoldStore type"
        );
        let plugin = include_str!("../../plugins/data_sink/manifoldlake/src/lib.rs");
        assert!(
            plugin.contains("DynamoDbCatalog::new"),
            "plugin catalog must open DynamoDB"
        );
        assert!(
            !plugin.contains("from_store_type"),
            "plugin catalog must not branch on ManifoldStore type"
        );
    }
}
