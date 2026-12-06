use clap::ValueEnum;
use serde_derive::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;

/// WAL backend selected by `WAL_STORAGE` / `--wal-storage`.
///
/// Unknown values are startup errors. There is no silent fallthrough to disk.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum)]
pub enum WalStorage {
    #[default]
    Disk,
    S3,
}

impl WalStorage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disk => "disk",
            Self::S3 => "s3",
        }
    }

    pub fn uses_local_disk_segments(self) -> bool {
        match self {
            Self::Disk => true,
            Self::S3 => false,
        }
    }
}

impl fmt::Display for WalStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for WalStorage {
    type Err = ConfigError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "disk" => Ok(Self::Disk),
            "s3" => Ok(Self::S3),
            other => Err(ConfigError::InvalidWalStorage(other.to_owned())),
        }
    }
}

/// Extract/load metadata storage selected by `mfd.mfd_el_storage_mode`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ElStorageMode {
    Local,
    #[default]
    S3,
}

impl ElStorageMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::S3 => "s3",
        }
    }
}

impl fmt::Display for ElStorageMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ElStorageMode {
    type Err = ConfigError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "local" => Ok(Self::Local),
            "s3" | "" => Ok(Self::S3),
            other => Err(ConfigError::InvalidElStorageMode(other.to_owned())),
        }
    }
}

/// ManifoldStore kind. Default is fjall; leftover YAML `sled` maps here. `slatedb` is explicit.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum, Deserialize, Serialize)]
pub enum ManifoldStoreKind {
    #[default]
    #[serde(rename = "fjall", alias = "sled")]
    #[value(name = "fjall", alias = "sled")]
    Fjall,
    #[serde(rename = "slatedb")]
    #[value(name = "slatedb")]
    SlateDb,
}

/// Durable Manifold KV store. Lock: `docs/docs/maintainers/manifold-store-kv.md`.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ManifoldStore {
    #[serde(rename = "type")]
    pub kind: ManifoldStoreKind,
    /// Leftover YAML; ignored. Not a remote table.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Required when `kind` is slatedb. `file://` is dev/test; production is S3/R2.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
    /// Optional S3-compatible endpoint (R2). Ignored for fjall.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// Optional region for the Store object client. Ignored for fjall.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    /// Path-style S3 (R2 default). Ignored for fjall.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path_style: Option<bool>,
}

impl ManifoldStore {
    pub fn fjall() -> Self {
        Self {
            kind: ManifoldStoreKind::Fjall,
            name: None,
            uri: None,
            endpoint: None,
            region: None,
            path_style: None,
        }
    }

    pub fn slatedb(uri: impl Into<String>) -> Self {
        Self {
            kind: ManifoldStoreKind::SlateDb,
            name: None,
            uri: Some(uri.into()),
            endpoint: None,
            region: None,
            path_style: None,
        }
    }
}

impl ManifoldStoreKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fjall => "fjall",
            Self::SlateDb => "slatedb",
        }
    }

    pub fn default_for_wal(_storage: WalStorage) -> Self {
        Self::Fjall
    }
}

impl FromStr for ManifoldStoreKind {
    type Err = ConfigError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" | "sled" | "fjall" => Ok(Self::Fjall),
            "slatedb" => Ok(Self::SlateDb),
            other => Err(ConfigError::InvalidManifoldStore(other.to_owned())),
        }
    }
}

impl ManifoldStore {
    pub fn from_kind(kind: ManifoldStoreKind) -> Self {
        Self {
            kind,
            name: None,
            uri: None,
            endpoint: None,
            region: None,
            path_style: None,
        }
    }

    pub fn object_opts(&self) -> mfd_wal_catalog::StoreObjectOpts {
        mfd_wal_catalog::StoreObjectOpts {
            endpoint: self.endpoint.clone(),
            region: self.region.clone(),
            path_style: self.path_style,
        }
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        match self.kind {
            ManifoldStoreKind::Fjall => Ok(()),
            ManifoldStoreKind::SlateDb => match self.uri.as_deref().map(str::trim) {
                Some(uri) if !uri.is_empty() => mfd_wal_catalog::StoreLocation::parse(uri)
                    .map(|_| ())
                    .map_err(|err| ConfigError::InvalidStore(err.to_string())),
                _ => Err(ConfigError::SlateDbUriRequired),
            },
        }
    }
}

/// S5: one live engine on a DATA_DIR. Fjall dir + slatedb type (or a live
/// slatedb prefix + fjall type) fail closed. No migrate in this RFC.
pub fn reject_engine_mix(
    kind: ManifoldStoreKind,
    store_dir: &std::path::Path,
    uri: Option<&str>,
) -> Result<(), ConfigError> {
    let fjall_dir = store_dir.join("fjall");
    match kind {
        ManifoldStoreKind::SlateDb => {
            if fjall_dir.is_dir() {
                return Err(ConfigError::InvalidStore(format!(
                    "DATA_DIR Manifold Store already has fjall at {}; type slatedb is a hard cutover, not a migrate",
                    fjall_dir.display()
                )));
            }
            if let Some(data_dir) = store_dir.parent() {
                let sled = data_dir.join("db");
                if sled.exists() {
                    return Err(ConfigError::InvalidStore(format!(
                        "leftover sled db at {} ; migrate on fjall first, then slatedb",
                        sled.display()
                    )));
                }
            }
            Ok(())
        }
        ManifoldStoreKind::Fjall => {
            if let Some(data_dir) = store_dir.parent() {
                let slate = data_dir.join("slatedb");
                if slate.is_dir()
                    && slate
                        .read_dir()
                        .map(|mut d| d.next().is_some())
                        .unwrap_or(false)
                {
                    return Err(ConfigError::InvalidStore(format!(
                        "DATA_DIR {} has a slatedb directory while type is fjall; one live engine, no migrate",
                        data_dir.display()
                    )));
                }
            }
            if let Some(uri) = uri.map(str::trim).filter(|u| !u.is_empty()) {
                let loc = mfd_wal_catalog::StoreLocation::parse(uri)
                    .map_err(|err| ConfigError::InvalidStore(err.to_string()))?;
                if loc.is_file() {
                    if let mfd_wal_catalog::StoreLocation::File { root } = &loc {
                        if root.exists()
                            && root
                                .read_dir()
                                .map(|mut d| d.next().is_some())
                                .unwrap_or(false)
                        {
                            return Err(ConfigError::InvalidStore(format!(
                                "SlateDB prefix at {} is non-empty; type fjall is a hard cutover, not a migrate",
                                root.display()
                            )));
                        }
                    }
                } else {
                    return Err(ConfigError::InvalidStore(
                        "mfd.store.uri is set while type is fjall; one live engine per DATA_DIR"
                            .into(),
                    ));
                }
            }
            Ok(())
        }
    }
}

/// S6: Store object prefix ≠ WAL payload prefix ≠ Iceberg warehouse.
pub fn reject_store_prefix_clash(
    uri: &str,
    wal_prefix: &str,
    warehouses: &[String],
) -> Result<(), ConfigError> {
    let loc = mfd_wal_catalog::StoreLocation::parse(uri)
        .map_err(|err| ConfigError::InvalidStore(err.to_string()))?;
    if mfd_wal_catalog::store_clashes_with_wal_prefix(&loc, wal_prefix) {
        return Err(ConfigError::InvalidStore(format!(
            "mfd.store.uri {uri} collides with WAL prefix {wal_prefix}"
        )));
    }
    for warehouse in warehouses {
        if mfd_wal_catalog::store_clashes_with_warehouse(&loc, warehouse) {
            return Err(ConfigError::InvalidStore(format!(
                "mfd.store.uri {uri} collides with Iceberg warehouse {warehouse}"
            )));
        }
        if mfd_wal_catalog::warehouse_clashes_with_wal_prefix(warehouse, wal_prefix) {
            return Err(ConfigError::InvalidStore(format!(
                "Iceberg warehouse {warehouse} collides with WAL prefix {wal_prefix}"
            )));
        }
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ConfigError {
    #[error("invalid WAL_STORAGE value '{0}'; expected disk or s3")]
    InvalidWalStorage(String),
    #[error("invalid mfd_el_storage_mode value '{0}'; expected local or s3")]
    InvalidElStorageMode(String),
    #[error("invalid mfd.store.type value '{0}'; expected fjall or slatedb (leftover sled maps to fjall); dynamodb is not Manifold Store")]
    InvalidManifoldStore(String),
    #[error("mfd.store.type=slatedb requires mfd.store.uri")]
    SlateDbUriRequired,
    #[error("{0}")]
    InvalidStore(String),
    #[error("Iceberg sink config is invalid: {0}")]
    IcebergConfigInvalid(String),
    #[error("pipeline '{0}' not found")]
    PipelineNotFound(String),
    #[error("{0}")]
    InvalidIdentity(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_each_wal_storage_value() {
        assert_eq!("disk".parse::<WalStorage>().unwrap(), WalStorage::Disk);
        assert_eq!("S3".parse::<WalStorage>().unwrap(), WalStorage::S3);
        assert!("clustered".parse::<WalStorage>().is_err());
    }

    #[test]
    fn unknown_wal_storage_is_an_error() {
        match "memory".parse::<WalStorage>() {
            Err(ConfigError::InvalidWalStorage(value)) => assert_eq!(value, "memory"),
            other => panic!("unexpected parse result: {other:?}"),
        }
    }

    #[test]
    fn parses_el_storage_mode() {
        assert_eq!(
            "local".parse::<ElStorageMode>().unwrap(),
            ElStorageMode::Local
        );
        assert_eq!("S3".parse::<ElStorageMode>().unwrap(), ElStorageMode::S3);
        assert!("memory".parse::<ElStorageMode>().is_err());
    }

    #[test]
    fn wal_storage_has_no_silent_default_for_unknown_values() {
        assert!("foo".parse::<WalStorage>().is_err());
        assert_eq!(WalStorage::default(), WalStorage::Disk);
    }

    #[test]
    fn src_has_no_stringly_wal_storage_s3_branches() {
        let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut offenders = Vec::new();
        for entry in walkdir::WalkDir::new(&root) {
            let entry = entry.unwrap();
            if entry.path().extension().and_then(|s| s.to_str()) != Some("rs") {
                continue;
            }
            let text = std::fs::read_to_string(entry.path()).unwrap();
            if text.contains("get_wal_storage().eq_ignore_ascii_case(\"s3\")") {
                offenders.push(entry.path().display().to_string());
            }
        }
        assert!(
            offenders.is_empty(),
            "WAL_STORAGE must be matched as WalStorage, found: {offenders:?}"
        );
    }

    #[test]
    fn default_for_wal_is_the_store_kind_resolver() {
        assert_eq!(
            ManifoldStoreKind::default_for_wal(WalStorage::Disk),
            ManifoldStoreKind::Fjall
        );
        assert_eq!(
            ManifoldStoreKind::default_for_wal(WalStorage::S3),
            ManifoldStoreKind::Fjall
        );
    }

    #[test]
    fn cloud_tables_store_aliases_are_invalid() {
        for raw in ["cloud-tables", "cloud_tables", "tables", "CLOUD_TABLES"] {
            match raw.parse::<ManifoldStoreKind>() {
                Err(ConfigError::InvalidManifoldStore(value)) => {
                    assert_eq!(value, raw.trim().to_ascii_lowercase());
                }
                other => panic!("{raw} should be invalid, got {other:?}"),
            }
        }
        assert!("dynamodb".parse::<ManifoldStoreKind>().is_err());
        assert_eq!(
            "sled".parse::<ManifoldStoreKind>().unwrap(),
            ManifoldStoreKind::Fjall
        );
        assert_eq!(
            "fjall".parse::<ManifoldStoreKind>().unwrap(),
            ManifoldStoreKind::Fjall
        );
        assert_eq!(
            "slatedb".parse::<ManifoldStoreKind>().unwrap(),
            ManifoldStoreKind::SlateDb
        );
    }

    #[test]
    fn mfd_store_yaml_sled_maps_to_fjall() {
        let store: ManifoldStore = serde_yaml::from_str("type: sled\n").unwrap();
        assert_eq!(store.kind, ManifoldStoreKind::Fjall);
        assert!(serde_yaml::from_str::<ManifoldStore>("type: dynamodb\nname: offsets\n").is_err());
    }

    #[test]
    fn mfd_store_yaml_slatedb_requires_uri() {
        let missing: ManifoldStore = serde_yaml::from_str("type: slatedb\n").unwrap();
        assert_eq!(missing.kind, ManifoldStoreKind::SlateDb);
        assert_eq!(missing.validate(), Err(ConfigError::SlateDbUriRequired));
        let store: ManifoldStore =
            serde_yaml::from_str("type: slatedb\nuri: s3://acme-mfd-store/tenants/acme/prod\n")
                .unwrap();
        assert_eq!(store.kind, ManifoldStoreKind::SlateDb);
        store.validate().unwrap();
    }

    #[test]
    fn data_dir_mix_fail_closed() {
        let root = tempfile::tempdir().unwrap();
        let store_dir = root.path().join("manifold-store");
        std::fs::create_dir_all(store_dir.join("fjall")).unwrap();
        assert!(reject_engine_mix(
            ManifoldStoreKind::SlateDb,
            &store_dir,
            Some("file:///tmp/slatedb")
        )
        .is_err());
        let empty = tempfile::tempdir().unwrap();
        reject_engine_mix(
            ManifoldStoreKind::SlateDb,
            empty.path(),
            Some("file:///tmp/slatedb"),
        )
        .unwrap();
    }

    #[test]
    fn store_prefix_clash_is_fail_closed() {
        reject_store_prefix_clash(
            "s3://acme/ten/ws/pipe/segments",
            "ten/ws/pipe/segments",
            &[],
        )
        .unwrap_err();
        reject_store_prefix_clash(
            "s3://acme/tenants/acme/prod",
            "ten/ws/pipe/segments",
            &["s3://acme".to_string()],
        )
        .unwrap();
        reject_store_prefix_clash(
            "s3://lake/wh",
            "ten/ws/pipe/segments",
            &["s3://lake/wh".to_string()],
        )
        .unwrap_err();
    }

    #[test]
    fn mfd_store_yaml_rejects_removed_cloud_tables() {
        for raw in [
            "type: cloud-tables\nname: t\n",
            "type: cloud_tables\nname: t\n",
            "type: tables\nname: t\n",
        ] {
            assert!(
                serde_yaml::from_str::<ManifoldStore>(raw).is_err(),
                "{raw} must not deserialize as ManifoldStore"
            );
        }
    }

    #[test]
    fn mfd_store_kv_lock_is_the_only_store_authority() {
        let lock = include_str!("../../docs/docs/maintainers/manifold-store-kv.md");
        assert!(lock.contains("This file is the authority for Manifold Store"));
        assert!(
            lock.contains("No sharding."),
            "lock must forbid sharding rather than encode a zero shard id"
        );
        assert!(
            !lock.contains("always `0`"),
            "lock must not keep a dormant ShardId"
        );
        assert!(
            lock.contains("not a Store trait implementation"),
            "sled is a migrate reader, not a third trait impl"
        );
        assert!(
            lock.contains("mfd.store.type=sled after cutover maps to fjall"),
            "leftover YAML sled is not a live engine choice"
        );
        assert!(
            lock.contains("checksums differ, fail closed"),
            "local vs S3 metadata.json conflict must be fail-closed"
        );
        assert!(
            lock.contains("unsupported for fjall") && lock.contains("supported for slatedb"),
            "ephemeral hosts are fjall-unsupported and slatedb-supported on a durable Store URI"
        );
        assert!(lock.contains("slatedb"), "live trait impls include slatedb");
        assert!(lock.contains("MUST NOT select an Iceberg catalog backend via mfd.store.type"));
        assert!(
            lock.contains("Writer OCC is CatalogFence on trait commit"),
            "fence is CatalogFence, not a leases family"
        );
        assert!(
            lock.contains("One live KV trait"),
            "ManifoldStore / ManifoldStoreRead is the only live KV"
        );
        assert!(
            lock.contains("The only `sled::open` is leftover"),
            "sled open is migrate-only"
        );
        assert!(
            lock.contains("StoreFamily::Journal"),
            "DDL journal is a Manifold Store family"
        );
        assert!(
            !lock.to_ascii_lowercase().contains("future clustered query"),
            "do not name extra readers as clustered query"
        );

        let changelog = include_str!("../../CHANGELOG.md");
        assert!(
            !changelog.contains("Manifold Store is sled (local) or DynamoDB (remote)"),
            "CHANGELOG must not lock DynamoDB as Manifold Store"
        );
        assert!(
            !changelog.contains("Catalog pointers MAY share that table"),
            "CHANGELOG must not keep lake catalog as Manifold Store"
        );

        let readme = include_str!("../../README.md");
        assert!(
            !readme.contains("`clustered`"),
            "README must not list clustered WAL as a live option"
        );
        assert!(
            !readme.contains("writer lease unavailable"),
            "README must not document writer leases"
        );
        assert!(
            !readme.contains("SKIPPR_STORE_TYPE=dynamodb"),
            "README must not teach DynamoDB Manifold Store"
        );
        assert!(
            !readme.contains("type: dynamodb"),
            "README must not teach mfd.store.type dynamodb"
        );
        assert!(
            !readme.contains("DynamoDbStore"),
            "README must not teach Python DynamoDbStore"
        );
        assert!(
            !readme.contains("offsets & leases"),
            "README must not describe Manifold Store as leases"
        );
        assert!(
            !readme.contains("clustered quorum"),
            "README must not list clustered WAL quorum"
        );

        let cutover = include_str!("../../docs/docs/maintainers/warehouse-sinks-cutover.md");
        assert!(
            cutover.contains("manifold-store-kv.md"),
            "warehouse cutover must defer Manifold Store to manifold-store-kv.md"
        );
        assert!(
            !cutover.contains("from_store_type"),
            "lake catalog must not be selected via mfd.store.type"
        );
        assert!(
            !cutover.contains("MAY be the ManifoldStore table"),
            "lake catalog_table is not Manifold Store"
        );

        let lake = include_str!("../../docs/docs/maintainers/manifoldlake-dbt-rest.md");
        assert!(
            !lake.contains("offset-store-dynamodb"),
            "lake e2e must not require the Manifold Store DynamoDB feature"
        );

        let runtime_plugins = include_str!("../../docs/docs/maintainers/runtime-plugins.md");
        assert!(
            runtime_plugins.contains("manifold-store-kv.md"),
            "runtime-plugins must defer Manifold Store to the lock"
        );
        assert!(
            !runtime_plugins.contains("backed by `sled`"),
            "runtime-plugins must not name sled as the live offsets engine"
        );

        let plugin_contract =
            include_str!("../../docs/docs/maintainers/runtime-plugin-contract.md");
        assert!(
            plugin_contract.contains("manifold-store-kv.md"),
            "runtime-plugin-contract must defer Manifold Store to the lock"
        );

        let transforms = include_str!("../../docs/docs/maintainers/stream-transforms.md");
        assert!(
            !transforms.contains("distributed key ownership"),
            "MV must not plan sharding"
        );

        let e2e_ymls = [
            include_str!("../../.github/actions/e2e/postgres_manifoldlake_cdc/mfd.yml"),
            include_str!("../../.github/actions/e2e/s3_manifoldlake_alter/mfd.yml"),
            include_str!("../../.github/actions/e2e/bike_hire_many/mfd.yml"),
            include_str!("../../.github/actions/e2e/s3_manifoldlake_evolve/mfd.yml"),
        ];
        for yml in e2e_ymls {
            assert!(
                !yml.contains("type: dynamodb"),
                "e2e mfd.yml must not select Manifold Store or lake catalog via store.type dynamodb"
            );
        }
        assert!(
            !include_str!("../../tests/manifoldlake_e2e/run.py").contains("type: dynamodb"),
            "manifoldlake e2e must not write mfd.store.type dynamodb"
        );
        assert!(
            !include_str!("../../tests/perf/run.py").contains("type: dynamodb"),
            "perf harness must not write mfd.store.type dynamodb"
        );
        assert!(
            !include_str!("../../tests/perf/query.py").contains("type: dynamodb"),
            "query harness must not write mfd.store.type dynamodb"
        );
        assert!(
            !include_str!("../../mfd.pyi").contains("class SledStore"),
            "Python stub must not export SledStore"
        );
        assert!(
            !include_str!("../../mfd.pyi").contains("class DynamoDbStore"),
            "Python stub must not export DynamoDbStore"
        );
        assert!(
            include_str!("../../mfd.pyi").contains("class FjallStore"),
            "Python stub must export FjallStore"
        );
        assert!(
            include_str!("../../mfd.pyi").contains("class SlateDbStore"),
            "Python stub must export SlateDbStore"
        );
        assert!(
            !include_str!("../../src/helpers/store_open.rs").contains("slatedb::Db"),
            "host callers MUST NOT name slatedb::Db"
        );
        let tables_prod = include_str!("../../src/sqlrt/tables.rs")
            .split("#[cfg(test)]")
            .next()
            .unwrap();
        let apply_prod = include_str!("../../src/compute/apply.rs")
            .split("#[cfg(test)]")
            .next()
            .unwrap();
        assert!(
            tables_prod.contains("open_configured_reader")
                && !tables_prod.contains("FjallReadStore::open"),
            "query extra readers share store_open, not a hard-coded fjall path"
        );
        assert!(
            apply_prod.contains("open_configured_reader")
                && !apply_prod.contains("FjallReadStore::open"),
            "compute extra readers share store_open, not a hard-coded fjall path"
        );
        let ingest_prod = include_str!("../../src/ingest_work.rs")
            .split("#[cfg(test)]")
            .next()
            .unwrap();
        assert!(
            ingest_prod.contains("live_kv_for_config")
                && !ingest_prod.contains("live_kv_for(&config.mfd_store_dir())"),
            "ingest live writer lookup is store_cache_key, not DATA_DIR"
        );
        let telemetry_prod = include_str!("../../src/telemetry/mod.rs")
            .split("#[cfg(test)]")
            .next()
            .unwrap();
        assert!(
            telemetry_prod.contains("live_kv_for_config")
                && !telemetry_prod.contains("live_kv_for(&config.mfd_store_dir())"),
            "telemetry live writer lookup is store_cache_key, not DATA_DIR"
        );
        assert!(
            !include_str!("../../crates/mfd-wal-catalog/src/slatedb_kv.rs").contains("SLATEDB_"),
            "no SLATEDB_* impl knobs"
        );
        assert!(
            include_str!("../../mfd.pyi").contains("Store: TypeAlias = FjallStore"),
            "Store alias stays FjallStore (default)"
        );
        assert!(
            !include_str!("../../src/helpers/offsets.rs").contains("fn vacuum("),
            "sled vacuum is not Manifold Store"
        );
        assert!(
            !include_str!("../../src/sqlrt/query.rs").contains("metadata/metadata.json"),
            "SHOW PIPELINE must not advertise leftover metadata.json as authority"
        );
        assert!(
            !include_str!("../../plugins/data_source/kinesis/src/kinesis.rs")
                .contains("kinesis_checkpoints"),
            "Kinesis resume must not be plugin-local seq files"
        );
        assert!(
            include_str!("../../plugins/data_source/kinesis/src/kinesis.rs")
                .contains("store_checkpoint_payload"),
            "Kinesis resume must use host Manifold Store checkpoints"
        );
        assert!(
            !include_str!("../../src/failpoint.rs").contains("clustered failpoint"),
            "catalog failpoints must not keep clustered WAL wording"
        );
        assert!(
            !include_str!("../../src/failpoint.rs").contains("AfterReplicaPayloadAck"),
            "replica payload-ack failpoint is clustered WAL"
        );
        assert!(
            !include_str!("../../crates/mfd-iceberg-catalog/src/lib.rs")
                .contains("MAY share the ManifoldStore table"),
            "lake catalog rustdoc must not share Manifold Store"
        );
        assert!(
            !include_str!("../../docs/docs/connectors/outputs/manifoldlake.md")
                .contains("May be the ManifoldStore table"),
            "public ManifoldLake docs must not share Manifold Store"
        );
        assert!(
            !include_str!("../../mfd.pyi").contains("MAY share the ManifoldStore table"),
            "Python stub must not share Manifold Store with the lake catalog"
        );
        assert!(
            !include_str!("../../src/sqlrt/query.rs").contains("offset database"),
            "RESET PIPELINE must not say offset database"
        );
        assert!(
            !include_str!("../../src/sqlrt/docs.rs")
                .contains("namespaces (name, enabled, fields), offsets, and schema"),
            "SHOW PIPELINE docs must not claim a live offsets dump"
        );
        assert!(
            !include_str!("../../.cursor/skills/manifold-regression/SKILL.md")
                .contains("DynamoDB Local Manifold Store"),
            "manifold-regression skill must not use DynamoDB as Manifold Store"
        );
        assert!(
            !include_str!("../../src/helpers/configuration.rs").contains("in Sled"),
            "stream aggregates live in Manifold Store, not Sled"
        );
        assert!(
            !include_str!("../../src/helpers/offsets.rs").contains("sled::IVec"),
            "offset API must not be typed as sled IVec"
        );
        assert!(
            !include_str!("../../docs/docs/configuration/overview.md")
                .contains("--store-type <fjall|sled>"),
            "public docs must not list sled as a live --store-type peer"
        );
    }

    #[test]
    fn live_kv_access_is_mfd_store_except_sled_migrate() {
        use std::path::{Path, PathBuf};

        fn production_src(path: &Path) -> String {
            let src = std::fs::read_to_string(path).unwrap();
            src.split("#[cfg(test)]").next().unwrap().to_string()
        }

        fn visit(dir: &Path, files: &mut Vec<PathBuf>) {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return;
            };
            for entry in entries {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
                    if matches!(name, "target" | "third_party" | "node_modules" | ".git") {
                        continue;
                    }
                    visit(&path, files);
                } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
                    files.push(path);
                }
            }
        }

        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut files = Vec::new();
        visit(&root.join("src"), &mut files);
        visit(&root.join("crates"), &mut files);

        let mut sled_opens = Vec::new();
        let mut builders = Vec::new();
        let mut slatedb_dbs = Vec::new();
        for path in &files {
            let rel = path
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .to_string();
            let prod = production_src(path);
            if prod.contains("sled::open") {
                sled_opens.push(rel.clone());
            }
            if prod.contains("Database::builder") {
                builders.push(rel.clone());
            }
            if prod.contains("slatedb::Db") {
                slatedb_dbs.push(rel);
            }
        }
        sled_opens.sort();
        builders.sort();
        slatedb_dbs.sort();
        assert_eq!(
            sled_opens,
            vec![
                "crates/mfd-wal-catalog/src/sled_migrate.rs".to_string(),
                "src/sqlrt/dst/store.rs".to_string(),
            ],
            "sled::open is migrate-only (sled_migrate + DST leftover fixture): {sled_opens:?}"
        );
        assert_eq!(
            builders,
            vec!["crates/mfd-wal-catalog/src/fjall_kv.rs".to_string()],
            "Database::builder is the fjall impl only: {builders:?}"
        );
        assert_eq!(
            slatedb_dbs,
            vec!["crates/mfd-wal-catalog/src/slatedb_kv.rs".to_string()],
            "callers MUST NOT name slatedb::Db: {slatedb_dbs:?}"
        );
    }
}
