//! Open the configured Manifold Store engine. One live kind per DATA_DIR (S4, S5).

use std::path::Path;
use std::sync::Arc;

use mfd_wal_catalog::{
    CatalogFence, FjallManifoldStore, FjallReadStore, ManifoldStore, ManifoldStoreRead,
    SlateDbManifoldStore, SlateDbReadStore, WalCatalogRead,
};

use crate::helpers::configuration::Config;
use crate::helpers::wal_storage::{
    reject_engine_mix, reject_store_prefix_clash, ManifoldStoreKind,
};

fn slatedb_uninitialized(err: &str) -> bool {
    err.contains("failed to find latest transactional object")
}

fn configured_kind(config: &Config) -> Result<ManifoldStoreKind, String> {
    config
        .resolved_manifold_store_kind()
        .map_err(|err| err.to_string())
}

pub fn store_cache_key(config: &Config) -> Result<String, String> {
    match configured_kind(config)? {
        ManifoldStoreKind::Fjall => Ok(config.mfd_store_dir()),
        ManifoldStoreKind::SlateDb => {
            let uri = config
                .mfd
                .as_ref()
                .and_then(|mfd| mfd.store.as_ref())
                .and_then(|store| store.uri.as_deref())
                .map(str::trim)
                .filter(|uri| !uri.is_empty())
                .ok_or_else(|| {
                    crate::helpers::wal_storage::ConfigError::SlateDbUriRequired.to_string()
                })?;
            Ok(uri.to_string())
        }
    }
}

pub fn validate_configured_store(config: &Config) -> Result<(), String> {
    let kind = configured_kind(config)?;
    let store = config.mfd.as_ref().and_then(|mfd| mfd.store.as_ref());
    if let Some(store) = store {
        store.validate().map_err(|err| err.to_string())?;
        if kind == ManifoldStoreKind::SlateDb {
            if let Some(uri) = store.uri.as_deref() {
                reject_store_prefix_clash(
                    uri,
                    &config.get_wal_s3_prefix(),
                    &config.iceberg_warehouses(),
                )
                .map_err(|err| err.to_string())?;
            }
        }
    } else if kind == ManifoldStoreKind::SlateDb {
        return Err(crate::helpers::wal_storage::ConfigError::SlateDbUriRequired.to_string());
    }
    let uri = store.and_then(|store| store.uri.as_deref());
    reject_engine_mix(kind, Path::new(&config.mfd_store_dir()), uri).map_err(|err| err.to_string())
}

pub fn open_configured_store(
    config: &Config,
    fence: CatalogFence,
) -> Result<Arc<dyn ManifoldStore>, String> {
    let kind = configured_kind(config)?;
    validate_configured_store(config)?;
    let store_dir = config.mfd_store_dir();
    match kind {
        ManifoldStoreKind::Fjall => FjallManifoldStore::open(&store_dir, fence)
            .map(|store| Arc::new(store) as Arc<dyn ManifoldStore>)
            .map_err(|err| err.to_string()),
        ManifoldStoreKind::SlateDb => {
            let store = config
                .mfd
                .as_ref()
                .and_then(|mfd| mfd.store.as_ref())
                .ok_or_else(|| {
                    crate::helpers::wal_storage::ConfigError::SlateDbUriRequired.to_string()
                })?;
            let uri = store.uri.as_deref().ok_or_else(|| {
                crate::helpers::wal_storage::ConfigError::SlateDbUriRequired.to_string()
            })?;
            SlateDbManifoldStore::open_uri(uri, &store.object_opts(), fence)
                .map(|store| Arc::new(store) as Arc<dyn ManifoldStore>)
                .map_err(|err| err.to_string())
        }
    }
}

pub fn open_configured_reader(
    config: &Config,
) -> Result<Option<Arc<dyn ManifoldStoreRead>>, String> {
    validate_configured_store(config)?;
    let key = store_cache_key(config)?;
    if let Some((kv, _)) = crate::helpers::offsets::live_kv_for(&key) {
        return Ok(Some(kv));
    }
    let dir = config.mfd_store_dir();
    match configured_kind(config)? {
        ManifoldStoreKind::Fjall => {
            if !Path::new(&dir).exists() {
                return Ok(None);
            }
            FjallReadStore::open(&dir)
                .map(|store| Some(Arc::new(store) as Arc<dyn ManifoldStoreRead>))
                .map_err(|err| err.to_string())
        }
        ManifoldStoreKind::SlateDb => {
            let store = config
                .mfd
                .as_ref()
                .and_then(|mfd| mfd.store.as_ref())
                .ok_or_else(|| {
                    crate::helpers::wal_storage::ConfigError::SlateDbUriRequired.to_string()
                })?;
            let uri = store.uri.as_deref().ok_or_else(|| {
                crate::helpers::wal_storage::ConfigError::SlateDbUriRequired.to_string()
            })?;
            match SlateDbReadStore::open_uri(uri, &store.object_opts()) {
                Ok(store) => Ok(Some(Arc::new(store) as Arc<dyn ManifoldStoreRead>)),
                Err(err) if slatedb_uninitialized(&err.to_string()) => Ok(None),
                Err(err) => Err(err.to_string()),
            }
        }
    }
}

pub fn open_configured_catalog_reader(config: &Config) -> Result<Arc<dyn WalCatalogRead>, String> {
    validate_configured_store(config)?;
    match configured_kind(config)? {
        ManifoldStoreKind::Fjall => {
            let dir = config.mfd_store_dir();
            FjallReadStore::open(&dir)
                .map(|store| Arc::new(store) as Arc<dyn WalCatalogRead>)
                .map_err(|err| err.to_string())
        }
        ManifoldStoreKind::SlateDb => {
            let store = config
                .mfd
                .as_ref()
                .and_then(|mfd| mfd.store.as_ref())
                .ok_or_else(|| {
                    crate::helpers::wal_storage::ConfigError::SlateDbUriRequired.to_string()
                })?;
            let uri = store.uri.as_deref().ok_or_else(|| {
                crate::helpers::wal_storage::ConfigError::SlateDbUriRequired.to_string()
            })?;
            SlateDbReadStore::open_uri(uri, &store.object_opts())
                .map(|store| Arc::new(store) as Arc<dyn WalCatalogRead>)
                .map_err(|err| err.to_string())
        }
    }
}
