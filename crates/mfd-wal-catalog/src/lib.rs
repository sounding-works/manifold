//! Manifold Store: local KV for WAL catalog, offsets, stream state, schema, journal.

mod apply;
mod error;
mod fjall_kv;
mod key;
mod kv;
mod kv_suite;
mod memory_kv;
mod row;
mod slatedb_kv;
mod store;
mod store_uri;
mod txn;

pub mod conformance;
pub use kv_suite::{
    assert_mfd_store_conformance, assert_mfd_store_durable, assert_mfd_store_full,
    assert_stale_fence_rejected,
};

pub use apply::validate_put;
pub use error::CatalogError;
pub use fjall_kv::{FjallManifoldStore, FjallReadStore};
pub use key::{CatalogKey, CatalogPrefix, CheckpointKey, CompactionId, OffsetHintKey};
pub use kv::{
    family_rest, reject_leftover_slice_keys, KvOp, ManifoldStore, ManifoldStoreRead, StoreFamily,
    STORE_FORMAT_VERSION,
};
pub use memory_kv::{
    catalog_commit, catalog_delete_prefix, catalog_get, catalog_query_prefix,
    catalog_sk_prefix_occupied, CatalogView, MemoryManifoldStore, MemoryWalCatalog,
};
pub use row::{
    CatalogFence, CatalogOp, CatalogRow, CatalogSeq, CommittedCheckpoint, CommittedOffset,
    CompactionRow, CompactionState, ControlBody, ControlRow, DeleteCond, FormatPhase, FormatRow,
    OffsetCursor, PayloadLocation, PutCond, SegmentIndexRow, SegmentRow, SeqRow, SliceBitmap,
    SliceDirEntry, FORMAT_VERSION,
};
pub use slatedb_kv::{SlateDbManifoldStore, SlateDbMemoryBackend, SlateDbReadStore};
pub use store::{query_all, reset_catalog, WalCatalogRead, WalCatalogStore};
pub use store_uri::{
    object_prefixes_clash, store_clashes_with_wal_prefix, store_clashes_with_warehouse,
    warehouse_clashes_with_wal_prefix, StoreLocation, StoreObjectOpts,
};
pub use txn::CatalogTxn;

#[cfg(test)]
mod tests {
    use mfd_identity::{CatalogEpoch, NodeId};

    use super::*;

    fn fence() -> CatalogFence {
        CatalogFence {
            owner: NodeId::generate(),
            epoch: CatalogEpoch::new(1),
        }
    }

    #[test]
    fn memory_conformance() {
        let store = MemoryWalCatalog::new();
        let f = fence();
        store.set_writer_fence(f.owner, f.epoch);
        assert_mfd_store_full(&store, f);
    }

    #[test]
    fn memory_kv_conformance() {
        let f = fence();
        let store = MemoryManifoldStore::open(f);
        assert_mfd_store_full(&store, f);
    }

    #[test]
    fn memory_released_lease_is_fenced() {
        let store = MemoryWalCatalog::new();
        let f = fence();
        store.set_writer_fence(f.owner, f.epoch);
        store.revoke_writer_fence();
        let mut txn = CatalogTxn::new();
        txn.put(
            CatalogKey::Format,
            CatalogRow::Format(FormatRow {
                version: FORMAT_VERSION,
                phase: FormatPhase::Imported,
                row_version: 0,
            }),
            PutCond::NotExists,
        )
        .unwrap();
        assert_eq!(
            WalCatalogStore::commit(&store, &txn, f).unwrap_err(),
            CatalogError::Fenced
        );
    }

    #[test]
    fn reset_catalog_drops_seq_and_format() {
        let store = MemoryWalCatalog::new();
        let f = fence();
        store.set_writer_fence(f.owner, f.epoch);
        let mut txn = CatalogTxn::new();
        txn.put(
            CatalogKey::Format,
            CatalogRow::Format(FormatRow {
                version: FORMAT_VERSION,
                phase: FormatPhase::Clean,
                row_version: 0,
            }),
            PutCond::NotExists,
        )
        .unwrap();
        txn.put(
            CatalogKey::Seq,
            CatalogRow::Seq(SeqRow {
                max_seq: CatalogSeq::new(3),
            }),
            PutCond::SeqAdvance,
        )
        .unwrap();
        WalCatalogStore::commit(&store, &txn, f).unwrap();
        reset_catalog(&store, f).unwrap();
        assert!(WalCatalogRead::get(&store, &CatalogKey::Format)
            .unwrap()
            .is_none());
        assert!(WalCatalogRead::get(&store, &CatalogKey::Seq)
            .unwrap()
            .is_none());
    }

    #[test]
    fn slatedb_memory_conformance() {
        let object_store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let prefix = unique_slate_prefix();
        let f = fence();
        let store =
            SlateDbManifoldStore::open(std::sync::Arc::clone(&object_store), &prefix, f).unwrap();
        assert_mfd_store_full(&store, f);
        drop(store);
        assert_mfd_store_durable(
            || {
                Box::new(
                    SlateDbManifoldStore::open(std::sync::Arc::clone(&object_store), &prefix, f)
                        .unwrap(),
                )
            },
            || {
                SlateDbManifoldStore::open(std::sync::Arc::clone(&object_store), &prefix, f)
                    .map(|s| Box::new(s) as Box<dyn ManifoldStore>)
            },
            || {
                SlateDbReadStore::open(std::sync::Arc::clone(&object_store), &prefix)
                    .map(|s| std::sync::Arc::new(s) as std::sync::Arc<dyn ManifoldStoreRead>)
            },
            f,
        );
    }

    #[test]
    fn slatedb_file_conformance() {
        let root = tempfile::tempdir().unwrap();
        let uri = format!("file://{}/slatedb", root.path().display());
        let f = fence();
        let store = SlateDbManifoldStore::open_uri(&uri, &StoreObjectOpts::default(), f).unwrap();
        assert_mfd_store_full(&store, f);
        drop(store);
        assert_mfd_store_durable(
            || {
                Box::new(
                    SlateDbManifoldStore::open_uri(&uri, &StoreObjectOpts::default(), f).unwrap(),
                )
            },
            || {
                SlateDbManifoldStore::open_uri(&uri, &StoreObjectOpts::default(), f)
                    .map(|s| Box::new(s) as Box<dyn ManifoldStore>)
            },
            || {
                SlateDbReadStore::open_uri(&uri, &StoreObjectOpts::default())
                    .map(|s| std::sync::Arc::new(s) as std::sync::Arc<dyn ManifoldStoreRead>)
            },
            f,
        );
    }

    fn unique_slate_prefix() -> String {
        use std::sync::atomic::{AtomicU64, Ordering};
        static SEQ: AtomicU64 = AtomicU64::new(1);
        format!("mfd-slate-{}", SEQ.fetch_add(1, Ordering::Relaxed))
    }

    #[test]
    fn fjall_conformance() {
        let dir = tempfile::tempdir().unwrap();
        let f = fence();
        let store = FjallManifoldStore::open(dir.path(), f).unwrap();
        assert_mfd_store_full(&store, f);
        drop(store);
        let path = dir.path().to_path_buf();
        assert_mfd_store_durable(
            || Box::new(FjallManifoldStore::open(&path, f).unwrap()),
            || FjallManifoldStore::open(&path, f).map(|s| Box::new(s) as Box<dyn ManifoldStore>),
            || {
                FjallReadStore::open(&path)
                    .map(|s| std::sync::Arc::new(s) as std::sync::Arc<dyn ManifoldStoreRead>)
            },
            f,
        );
    }

    #[test]
    fn leftover_slice_sk_decode_fails_closed() {
        let err = CatalogKey::decode("wal#slice#live-seg#0").unwrap_err();
        assert!(err.to_string().contains("not supported"), "{err}");
    }

    #[test]
    fn leftover_slice_prefix_probe_fails_closed() {
        let f = fence();
        let store = MemoryManifoldStore::open(f);
        ManifoldStore::commit(
            &store,
            &[KvOp::Put {
                key: StoreFamily::Catalog.key(b"wal#slice#leftover#0"),
                value: vec![1],
            }],
            f,
        )
        .unwrap();
        assert!(crate::memory_kv::catalog_sk_prefix_occupied(&store, "wal#slice#").unwrap());
        let err = reject_leftover_slice_keys(&store).unwrap_err().to_string();
        assert!(err.contains("is not supported"), "{err}");
        assert!(err.contains("delete or re-discover"), "{err}");
        let empty = MemoryManifoldStore::open(f);
        assert!(!crate::memory_kv::catalog_sk_prefix_occupied(&empty, "wal#slice#").unwrap());
        reject_leftover_slice_keys(&empty).unwrap();
    }

    #[test]
    fn slatedb_leftover_slice_prefix_probe_fails_closed() {
        let object_store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let prefix = unique_slate_prefix();
        let f = fence();
        let store =
            SlateDbManifoldStore::open(std::sync::Arc::clone(&object_store), &prefix, f).unwrap();
        ManifoldStore::commit(
            &store,
            &[KvOp::Put {
                key: StoreFamily::Catalog.key(b"wal#slice#leftover#0"),
                value: vec![1],
            }],
            f,
        )
        .unwrap();
        ManifoldStore::flush_durable(&store).unwrap();
        assert!(WalCatalogRead::catalog_sk_prefix_occupied(&store, "wal#slice#").unwrap());
        let err = reject_leftover_slice_keys(&store).unwrap_err().to_string();
        assert!(err.contains("is not supported"), "{err}");
        let reader = SlateDbReadStore::open(std::sync::Arc::clone(&object_store), &prefix).unwrap();
        assert!(WalCatalogRead::catalog_sk_prefix_occupied(&reader, "wal#slice#").unwrap());
        let empty = SlateDbManifoldStore::open(object_store, unique_slate_prefix(), f).unwrap();
        assert!(!WalCatalogRead::catalog_sk_prefix_occupied(&empty, "wal#slice#").unwrap());
    }
}
