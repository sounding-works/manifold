//! DST: every Manifold Store backend runs the shared use/failure suite (RFC 0002 S3).

use std::sync::Arc;

use mfd_wal_catalog::{
    assert_mfd_store_durable, assert_mfd_store_full, CatalogFence, FjallManifoldStore,
    FjallReadStore, ManifoldStore, ManifoldStoreRead, MemoryManifoldStore, SlateDbManifoldStore,
    SlateDbMemoryBackend, SlateDbReadStore, StoreObjectOpts,
};

use crate::discover::{Metadata, PipelineMetadata};
use crate::helpers::configuration::Config;
use crate::helpers::schema_store::{load_pipeline_schema, persist_pipeline_schema};
use crate::helpers::wal_storage::{
    reject_engine_mix, reject_store_prefix_clash, ConfigError, ManifoldStoreKind,
};

fn shred_roundtrip(store: &dyn ManifoldStore, fence: CatalogFence) {
    let mut md = PipelineMetadata::new(&Config::new());
    md.name = "orders".into();
    let mut root = Metadata::new().unwrap();
    root.field_id = 1;
    root.out_field_name = "id".into();
    let mut child = Metadata::new().unwrap();
    child.field_id = 2;
    child.out_field_name = "amount".into();
    root.fields.insert("amount".into(), child);
    md.metadata.insert("trips".into(), root);
    persist_pipeline_schema(store, fence, &md).unwrap();
    store.flush_durable().unwrap();
    let loaded = load_pipeline_schema(store, "orders").unwrap().unwrap();
    assert_eq!(loaded.schema_id, md.schema_id);
    assert_eq!(
        loaded.metadata["trips"].fields["amount"].out_field_name,
        "amount"
    );
}

#[test]
fn i_memory_store_suite() {
    let f = CatalogFence::local();
    let store = MemoryManifoldStore::open(f);
    assert_mfd_store_full(&store, f);
    shred_roundtrip(&store, f);
}

#[test]
fn i_fjall_store_suite() {
    let dir = tempfile::tempdir().unwrap();
    let f = CatalogFence::local();
    let store = FjallManifoldStore::open(dir.path(), f).unwrap();
    assert_mfd_store_full(&store, f);
    shred_roundtrip(&store, f);
    drop(store);
    let path = dir.path().to_path_buf();
    assert_mfd_store_durable(
        || Box::new(FjallManifoldStore::open(&path, f).unwrap()),
        || FjallManifoldStore::open(&path, f).map(|s| Box::new(s) as Box<dyn ManifoldStore>),
        || FjallReadStore::open(&path).map(|s| Arc::new(s) as Arc<dyn ManifoldStoreRead>),
        f,
    );
}

#[test]
fn i_slatedb_memory_store_suite() {
    let backend = SlateDbMemoryBackend::new("mfd-dst-slate-mem");
    let f = CatalogFence::local();
    let store = backend.open(f).unwrap();
    assert_mfd_store_full(&store, f);
    shred_roundtrip(&store, f);
    drop(store);
    assert_mfd_store_durable(
        || Box::new(backend.open(f).unwrap()),
        || {
            backend
                .open(f)
                .map(|s| Box::new(s) as Box<dyn ManifoldStore>)
        },
        || {
            backend
                .open_reader()
                .map(|s| Arc::new(s) as Arc<dyn ManifoldStoreRead>)
        },
        f,
    );
}

#[test]
fn i_slatedb_file_store_suite() {
    let root = tempfile::tempdir().unwrap();
    let uri = format!("file://{}/slatedb", root.path().display());
    let f = CatalogFence::local();
    let store = SlateDbManifoldStore::open_uri(&uri, &StoreObjectOpts::default(), f).unwrap();
    assert_mfd_store_full(&store, f);
    shred_roundtrip(&store, f);
    drop(store);
    assert_mfd_store_durable(
        || Box::new(SlateDbManifoldStore::open_uri(&uri, &StoreObjectOpts::default(), f).unwrap()),
        || {
            SlateDbManifoldStore::open_uri(&uri, &StoreObjectOpts::default(), f)
                .map(|s| Box::new(s) as Box<dyn ManifoldStore>)
        },
        || {
            SlateDbReadStore::open_uri(&uri, &StoreObjectOpts::default())
                .map(|s| Arc::new(s) as Arc<dyn ManifoldStoreRead>)
        },
        f,
    );
}

#[test]
fn i_store_config_failures() {
    let missing: crate::helpers::wal_storage::ManifoldStore =
        serde_yaml::from_str("type: slatedb\n").unwrap();
    assert_eq!(missing.validate(), Err(ConfigError::SlateDbUriRequired));
    assert!(
        serde_yaml::from_str::<crate::helpers::wal_storage::ManifoldStore>("type: dynamodb\n")
            .is_err()
    );
    let bad_uri: crate::helpers::wal_storage::ManifoldStore =
        serde_yaml::from_str("type: slatedb\nuri: http://example/store\n").unwrap();
    assert!(matches!(
        bad_uri.validate(),
        Err(ConfigError::InvalidStore(_))
    ));
    let empty_uri: crate::helpers::wal_storage::ManifoldStore =
        serde_yaml::from_str("type: slatedb\nuri: \"\"\n").unwrap();
    assert_eq!(empty_uri.validate(), Err(ConfigError::SlateDbUriRequired));
    let relative: crate::helpers::wal_storage::ManifoldStore =
        serde_yaml::from_str("type: slatedb\nuri: file://relative/slatedb\n").unwrap();
    assert!(matches!(
        relative.validate(),
        Err(ConfigError::InvalidStore(_))
    ));
    let root = tempfile::tempdir().unwrap();
    let store_dir = root.path().join("manifold-store");
    std::fs::create_dir_all(store_dir.join("fjall")).unwrap();
    assert!(reject_engine_mix(
        ManifoldStoreKind::SlateDb,
        &store_dir,
        Some("file:///tmp/slatedb")
    )
    .is_err());
    let fjall_root = tempfile::tempdir().unwrap();
    let fjall_store = fjall_root.path().join("manifold-store");
    std::fs::create_dir_all(fjall_root.path().join("slatedb")).unwrap();
    std::fs::write(fjall_root.path().join("slatedb").join("manifest"), b"x").unwrap();
    std::fs::create_dir_all(&fjall_store).unwrap();
    assert!(reject_engine_mix(ManifoldStoreKind::Fjall, &fjall_store, None).is_err());
    let sled_root = tempfile::tempdir().unwrap();
    let sled_store = sled_root.path().join("manifold-store");
    std::fs::create_dir_all(&sled_store).unwrap();
    std::fs::write(sled_root.path().join("db"), b"sled").unwrap();
    assert!(reject_engine_mix(
        ManifoldStoreKind::SlateDb,
        &sled_store,
        Some("file:///tmp/slatedb")
    )
    .is_err());
    reject_store_prefix_clash(
        "s3://acme/ten/ws/pipe/segments",
        "ten/ws/pipe/segments",
        &[],
    )
    .unwrap_err();
    reject_store_prefix_clash(
        "s3://acme/tenants/acme/prod",
        "ten/ws/pipe/segments",
        &[String::from("s3://acme/tenants/acme/prod")],
    )
    .unwrap_err();
}

#[test]
fn i_store_suite_is_one_sot() {
    let src = include_str!("../../../crates/mfd-wal-catalog/src/kv_suite.rs");
    assert!(src.contains("fn every_family_roundtrip"));
    assert!(src.contains("fn mixed_put_and_delete_same_txn"));
    assert!(src.contains("fn pin_prefix_isolation"));
    assert!(src.contains("fn assert_mfd_store_durable"));
    assert!(!src.contains("SLATEDB_"));
}
