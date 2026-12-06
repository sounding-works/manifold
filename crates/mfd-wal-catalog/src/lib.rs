//! Manifold Store: local KV for WAL catalog, offsets, stream state, schema, journal.

mod apply;
mod error;
mod fjall_kv;
mod key;
mod kv;
#[cfg(test)]
mod kv_conformance;
mod memory_kv;
mod row;
mod slatedb_kv;
mod sled_migrate;
mod store;
mod store_uri;
mod txn;

pub mod conformance;

pub use apply::validate_put;
pub use error::CatalogError;
pub use fjall_kv::{FjallManifoldStore, FjallReadStore};
pub use key::{CatalogKey, CatalogPrefix, CheckpointKey, CompactionId, OffsetHintKey};
pub use kv::{
    family_rest, KvOp, ManifoldStore, ManifoldStoreRead, StoreFamily, STORE_FORMAT_VERSION,
};
pub use memory_kv::{
    catalog_commit, catalog_delete_prefix, catalog_get, catalog_query_prefix, CatalogView,
    MemoryManifoldStore, MemoryWalCatalog,
};
pub use row::{
    CatalogFence, CatalogOp, CatalogRow, CatalogSeq, CommittedCheckpoint, CommittedOffset,
    CompactionRow, CompactionState, ControlBody, ControlRow, DeleteCond, FormatPhase, FormatRow,
    LegacySliceRow, PayloadLocation, PutCond, SegmentIndexRow, SegmentRow, SeqRow, SliceBitmap,
    SliceDirEntry, FORMAT_VERSION,
};
pub use slatedb_kv::{SlateDbManifoldStore, SlateDbReadStore};
pub use sled_migrate::{
    lookup_miss_in_sled, migrate_sled_db, migrate_sled_db_step, MigrateStatus, SLED_TREES,
};
pub use store::{query_all, reset_catalog, WalCatalogRead, WalCatalogStore};
pub use store_uri::{
    object_prefixes_clash, store_clashes_with_wal_prefix, store_clashes_with_warehouse,
    warehouse_clashes_with_wal_prefix, StoreLocation, StoreObjectOpts,
};
pub use txn::CatalogTxn;

#[cfg(test)]
mod tests {
    use mfd_lease::{LeaseEpoch, NodeId};

    use super::*;

    fn fence() -> CatalogFence {
        CatalogFence {
            owner: NodeId::generate(),
            epoch: LeaseEpoch::new(1),
        }
    }

    #[test]
    fn memory_conformance() {
        let store = MemoryWalCatalog::new();
        let f = fence();
        store.set_writer_fence(f.owner, f.epoch);
        conformance::assert_wal_catalog_conformance(&store, f);
        kv_conformance::assert_mfd_store_conformance(&store, f);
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
    fn slatedb_conformance() {
        let object_store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let f = fence();
        let store = SlateDbManifoldStore::open(object_store, unique_slate_prefix(), f).unwrap();
        conformance::assert_wal_catalog_conformance(&store, f);
        kv_conformance::assert_mfd_store_conformance(&store, f);
        kv_conformance::assert_stale_fence_rejected(
            &store,
            f,
            CatalogFence {
                owner: mfd_lease::NodeId::generate(),
                epoch: mfd_lease::LeaseEpoch::new(99),
            },
        );
        ManifoldStore::flush_durable(&store).unwrap();
    }

    #[test]
    fn slatedb_second_writer_is_fenced() {
        let object_store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let prefix = unique_slate_prefix();
        let f = fence();
        let first =
            SlateDbManifoldStore::open(std::sync::Arc::clone(&object_store), &prefix, f).unwrap();
        ManifoldStore::commit(
            &first,
            &[KvOp::Put {
                key: StoreFamily::Offsets.key(b"w1"),
                value: b"a".to_vec(),
            }],
            f,
        )
        .unwrap();
        match SlateDbManifoldStore::open(std::sync::Arc::clone(&object_store), &prefix, f) {
            Ok(second) => {
                let commit_err = ManifoldStore::commit(
                    &first,
                    &[KvOp::Put {
                        key: StoreFamily::Offsets.key(b"w1"),
                        value: b"stale".to_vec(),
                    }],
                    f,
                );
                let flush_err = ManifoldStore::flush_durable(&first);
                assert!(
                    matches!(commit_err, Err(CatalogError::Fenced))
                        || matches!(flush_err, Err(CatalogError::Fenced)),
                    "second Db::open must fence the previous writer, commit={commit_err:?} flush={flush_err:?}"
                );
                ManifoldStore::commit(
                    &second,
                    &[KvOp::Put {
                        key: StoreFamily::Offsets.key(b"w2"),
                        value: b"b".to_vec(),
                    }],
                    f,
                )
                .unwrap();
            }
            Err(err) => {
                assert!(
                    matches!(err, CatalogError::Fenced | CatalogError::Io(_)),
                    "second writer must fail closed, got {err}"
                );
            }
        }
    }

    #[test]
    fn slatedb_pin_isolation() {
        let object_store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let f = fence();
        let store = SlateDbManifoldStore::open(object_store, unique_slate_prefix(), f).unwrap();
        let key = StoreFamily::StoreMeta.key(b"pin");
        ManifoldStore::commit(
            &store,
            &[KvOp::Put {
                key: key.clone(),
                value: b"before".to_vec(),
            }],
            f,
        )
        .unwrap();
        let pin = store.pin().unwrap();
        ManifoldStore::commit(
            &store,
            &[KvOp::Put {
                key: key.clone(),
                value: b"after".to_vec(),
            }],
            f,
        )
        .unwrap();
        assert_eq!(
            pin.get(&key).unwrap().as_deref(),
            Some(b"before".as_slice())
        );
        assert_eq!(
            ManifoldStoreRead::get(&store, &key).unwrap().as_deref(),
            Some(b"after".as_slice())
        );
    }

    #[test]
    fn slatedb_flush_durable_visible_to_new_reader() {
        let object_store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let prefix = unique_slate_prefix();
        let f = fence();
        let key = StoreFamily::Catalog.key(b"wal#seq");
        {
            let writer =
                SlateDbManifoldStore::open(std::sync::Arc::clone(&object_store), &prefix, f)
                    .unwrap();
            ManifoldStore::commit(
                &writer,
                &[KvOp::Put {
                    key: key.clone(),
                    value: b"v1".to_vec(),
                }],
                f,
            )
            .unwrap();
            ManifoldStore::flush_durable(&writer).unwrap();
        }
        let reader = SlateDbReadStore::open(std::sync::Arc::clone(&object_store), &prefix).unwrap();
        assert_eq!(
            ManifoldStoreRead::get(&reader, &key).unwrap().as_deref(),
            Some(b"v1".as_slice())
        );
    }

    #[test]
    fn slatedb_reopen_same_prefix_reads_flushed_keys() {
        let object_store: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::memory::InMemory::new());
        let prefix = unique_slate_prefix();
        let f = fence();
        let key = StoreFamily::Offsets.key(b"ns-part");
        {
            let store =
                SlateDbManifoldStore::open(std::sync::Arc::clone(&object_store), &prefix, f)
                    .unwrap();
            ManifoldStore::commit(
                &store,
                &[KvOp::Put {
                    key: key.clone(),
                    value: b"one".to_vec(),
                }],
                f,
            )
            .unwrap();
            ManifoldStore::flush_durable(&store).unwrap();
        }
        let store = SlateDbManifoldStore::open(object_store, &prefix, f).unwrap();
        assert_eq!(
            ManifoldStoreRead::get(&store, &key).unwrap().as_deref(),
            Some(b"one".as_slice())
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
        conformance::assert_wal_catalog_conformance(&store, f);
        kv_conformance::assert_mfd_store_conformance(&store, f);
        ManifoldStore::flush_durable(&store).unwrap();
    }

    #[test]
    fn fjall_second_writer_fail_closed() {
        let dir = tempfile::tempdir().unwrap();
        let f = fence();
        let _first = FjallManifoldStore::open(dir.path(), f).unwrap();
        let err = match FjallManifoldStore::open(dir.path(), f) {
            Ok(_) => panic!("second writer must fail closed"),
            Err(err) => err,
        };
        assert!(
            matches!(err, CatalogError::Io(ref msg) if msg.contains("already writing")),
            "second writer must fail closed, got {err}"
        );
    }

    #[test]
    fn fjall_reader_pins_committed_keys_while_writer_holds_lock() {
        let dir = tempfile::tempdir().unwrap();
        let f = fence();
        let writer = FjallManifoldStore::open(dir.path(), f).unwrap();
        ManifoldStore::commit(
            &writer,
            &[KvOp::Put {
                key: StoreFamily::Catalog.key(b"wal#seq"),
                value: b"v1".to_vec(),
            }],
            f,
        )
        .unwrap();
        ManifoldStore::flush_durable(&writer).unwrap();
        let reader = FjallReadStore::open(dir.path()).unwrap();
        assert_eq!(
            ManifoldStoreRead::get(&reader, &StoreFamily::Catalog.key(b"wal#seq"))
                .unwrap()
                .as_deref(),
            Some(b"v1".as_slice())
        );
        assert!(
            FjallManifoldStore::open(dir.path(), f).is_err(),
            "reader pin must not drop the writer lock"
        );
    }

    #[test]
    fn fjall_open_read_pin_does_not_see_later_writes() {
        let dir = tempfile::tempdir().unwrap();
        let f = fence();
        let store = FjallManifoldStore::open(dir.path(), f).unwrap();
        kv_conformance::assert_mfd_store_conformance(&store, f);
    }

    fn seed_offset_keys(sled_path: &std::path::Path, n: u32) {
        let db = sled::open(sled_path).unwrap();
        let tree = db.open_tree("offsets").unwrap();
        for i in 0..n {
            tree.insert(
                format!("k{i:03}").into_bytes(),
                format!("v{i}").into_bytes(),
            )
            .unwrap();
        }
        db.flush().unwrap();
    }

    #[test]
    fn sled_migrate_copies_trees_and_archives() {
        let root = tempfile::tempdir().unwrap();
        let sled_path = root.path().join("db");
        let db = sled::open(&sled_path).unwrap();
        db.open_tree("offsets")
            .unwrap()
            .insert(b"ns-p", b"off")
            .unwrap();
        db.open_tree("offsets")
            .unwrap()
            .insert(b"migration#ws#p", b"journal")
            .unwrap();
        db.open_tree("wal_catalog")
            .unwrap()
            .insert(b"wal#seq", b"seq")
            .unwrap();
        db.open_tree("stream_state")
            .unwrap()
            .insert(b"meta/p/id", b"st")
            .unwrap();
        db.flush().unwrap();
        drop(db);

        let f = fence();
        let store = FjallManifoldStore::open(root.path().join("store"), f).unwrap();
        match migrate_sled_db(&store, f, &sled_path, 1).unwrap() {
            MigrateStatus::Complete { archived_to } => {
                assert!(archived_to.exists());
                assert!(!sled_path.exists());
            }
            other => panic!("happy path drains in one open, got {other:?}"),
        }
        assert_eq!(
            ManifoldStoreRead::get(&store, &StoreFamily::Offsets.key(b"ns-p"))
                .unwrap()
                .as_deref(),
            Some(b"off".as_slice())
        );
        assert_eq!(
            ManifoldStoreRead::get(&store, &StoreFamily::Journal.key(b"migration#ws#p"))
                .unwrap()
                .as_deref(),
            Some(b"journal".as_slice())
        );
        assert_eq!(
            ManifoldStoreRead::get(&store, &StoreFamily::Offsets.key(b"migration#ws#p")).unwrap(),
            None,
            "leftover sled journal keys must not stay in offsets"
        );
        assert_eq!(
            ManifoldStoreRead::get(&store, &StoreFamily::Catalog.key(b"wal#seq"))
                .unwrap()
                .as_deref(),
            Some(b"seq".as_slice())
        );
        assert_eq!(
            ManifoldStoreRead::get(&store, &StoreFamily::StreamState.key(b"meta/p/id"))
                .unwrap()
                .as_deref(),
            Some(b"st".as_slice())
        );
    }

    #[test]
    fn sled_migrate_happy_path_ranges_from_cursor_not_full_scan() {
        let root = tempfile::tempdir().unwrap();
        let sled_path = root.path().join("db");
        seed_offset_keys(&sled_path, 256);
        let f = fence();
        let store = FjallManifoldStore::open(root.path().join("store"), f).unwrap();
        let _ = crate::sled_migrate::take_keys_visited();
        match migrate_sled_db_step(&store, f, &sled_path, 1).unwrap() {
            MigrateStatus::InProgress {
                tree,
                remaining_hint,
            } => {
                assert_eq!(tree, "offsets");
                assert_eq!(remaining_hint, 64);
            }
            other => panic!("expected one batch, got {other:?}"),
        }
        let first = crate::sled_migrate::take_keys_visited();
        assert_eq!(first, 64, "first batch visits only the first 64 keys");
        match migrate_sled_db(&store, f, &sled_path, 1).unwrap() {
            MigrateStatus::Complete { .. } => {}
            other => panic!("drain should finish, got {other:?}"),
        }
        let rest = crate::sled_migrate::take_keys_visited();
        assert_eq!(
            rest, 192,
            "resume must range after last_key (192 remaining), not rescan 256"
        );
        assert_eq!(
            ManifoldStoreRead::get(&store, &StoreFamily::Offsets.key(b"k255"))
                .unwrap()
                .as_deref(),
            Some(b"v255".as_slice())
        );
    }

    #[test]
    fn sled_migrate_one_open_visits_each_key_once() {
        let root = tempfile::tempdir().unwrap();
        let sled_path = root.path().join("db");
        seed_offset_keys(&sled_path, 256);
        let f = fence();
        let store = FjallManifoldStore::open(root.path().join("store"), f).unwrap();
        let _ = crate::sled_migrate::take_keys_visited();
        match migrate_sled_db(&store, f, &sled_path, 1).unwrap() {
            MigrateStatus::Complete { .. } => {}
            other => panic!("expected complete, got {other:?}"),
        }
        assert_eq!(
            crate::sled_migrate::take_keys_visited(),
            256,
            "happy path must not rescan already-copied keys"
        );
    }

    #[test]
    fn sled_migrate_miss_fallback_during_copy() {
        let root = tempfile::tempdir().unwrap();
        let sled_path = root.path().join("db");
        let db = sled::open(&sled_path).unwrap();
        let tree = db.open_tree("offsets").unwrap();
        for i in 0..80u32 {
            tree.insert(
                format!("k{i:03}").into_bytes(),
                format!("v{i}").into_bytes(),
            )
            .unwrap();
        }
        tree.insert(b"migration#ws#p", b"journal").unwrap();
        db.flush().unwrap();
        drop(tree);
        drop(db);

        let f = fence();
        let store = FjallManifoldStore::open(root.path().join("store"), f).unwrap();
        match migrate_sled_db_step(&store, f, &sled_path, 1).unwrap() {
            MigrateStatus::InProgress { tree, .. } => assert_eq!(tree, "offsets"),
            other => panic!("expected in-progress copy, got {other:?}"),
        }
        assert_eq!(
            ManifoldStoreRead::get(&store, &StoreFamily::Offsets.key(b"k000"))
                .unwrap()
                .as_deref(),
            Some(b"v0".as_slice())
        );
        assert_eq!(
            ManifoldStoreRead::get(&store, &StoreFamily::Offsets.key(b"k079")).unwrap(),
            None,
            "keys past the copy batch stay in sled until later batches"
        );
        assert_eq!(
            lookup_miss_in_sled(&sled_path, StoreFamily::Offsets, b"k079")
                .unwrap()
                .as_deref(),
            Some(b"v79".as_slice())
        );
        assert_eq!(
            lookup_miss_in_sled(&sled_path, StoreFamily::Journal, b"migration#ws#p")
                .unwrap()
                .as_deref(),
            Some(b"journal".as_slice())
        );
        ManifoldStore::commit(
            &store,
            &[KvOp::Put {
                key: StoreFamily::Offsets.key(b"live"),
                value: b"ingest".to_vec(),
            }],
            f,
        )
        .unwrap();
        assert_eq!(
            ManifoldStoreRead::get(&store, &StoreFamily::Offsets.key(b"live"))
                .unwrap()
                .as_deref(),
            Some(b"ingest".as_slice()),
            "ingest against fjall continues while sled copy is in progress"
        );
    }

    #[test]
    fn sled_migrate_crash_resume_from_cursor() {
        let root = tempfile::tempdir().unwrap();
        let sled_path = root.path().join("db");
        let db = sled::open(&sled_path).unwrap();
        let tree = db.open_tree("offsets").unwrap();
        for i in 0..80u32 {
            tree.insert(
                format!("k{i:03}").into_bytes(),
                format!("v{i}").into_bytes(),
            )
            .unwrap();
        }
        db.flush().unwrap();
        drop(tree);
        drop(db);

        let f = fence();
        let store_path = root.path().join("store");
        {
            let store = FjallManifoldStore::open(&store_path, f).unwrap();
            match migrate_sled_db_step(&store, f, &sled_path, 1).unwrap() {
                MigrateStatus::InProgress { .. } => {}
                other => panic!("expected in-progress, got {other:?}"),
            }
            drop(store);
        }
        let store = FjallManifoldStore::open(&store_path, f).unwrap();
        let _ = crate::sled_migrate::take_keys_visited();
        match migrate_sled_db(&store, f, &sled_path, 1).unwrap() {
            MigrateStatus::Complete { .. } => {}
            other => panic!("resume drain should complete, got {other:?}"),
        }
        assert_eq!(
            crate::sled_migrate::take_keys_visited(),
            16,
            "crash resume ranges after last_key (80-64), does not rescan"
        );
        assert_eq!(
            ManifoldStoreRead::get(&store, &StoreFamily::Offsets.key(b"k079"))
                .unwrap()
                .as_deref(),
            Some(b"v79".as_slice())
        );
    }

    #[test]
    fn leftover_sled_after_archive_is_ignored() {
        let root = tempfile::tempdir().unwrap();
        let archived = root.path().join("db.sled-migrated-3");
        std::fs::create_dir_all(&archived).unwrap();
        let f = fence();
        let store = FjallManifoldStore::open(root.path().join("store"), f).unwrap();
        assert_eq!(
            migrate_sled_db(&store, f, &archived, 3).unwrap(),
            MigrateStatus::NoSled
        );
    }

    #[test]
    fn sled_migrate_missing_path_is_nosled() {
        let root = tempfile::tempdir().unwrap();
        let f = fence();
        let store = FjallManifoldStore::open(root.path().join("store"), f).unwrap();
        assert_eq!(
            migrate_sled_db(&store, f, &root.path().join("db"), 1).unwrap(),
            MigrateStatus::NoSled
        );
    }

    #[test]
    fn sled_migrate_skips_missing_tree() {
        let root = tempfile::tempdir().unwrap();
        let sled_path = root.path().join("db");
        let db = sled::open(&sled_path).unwrap();
        db.open_tree("wal_catalog")
            .unwrap()
            .insert(b"wal#seq", b"seq")
            .unwrap();
        db.flush().unwrap();
        drop(db);
        let f = fence();
        let store = FjallManifoldStore::open(root.path().join("store"), f).unwrap();
        match migrate_sled_db(&store, f, &sled_path, 1).unwrap() {
            MigrateStatus::Complete { .. } => {}
            other => panic!("expected complete, got {other:?}"),
        }
        assert_eq!(
            ManifoldStoreRead::get(&store, &StoreFamily::Catalog.key(b"wal#seq"))
                .unwrap()
                .as_deref(),
            Some(b"seq".as_slice())
        );
    }

    #[test]
    fn sled_migrate_corrupt_cursor_fail_closes() {
        let root = tempfile::tempdir().unwrap();
        let sled_path = root.path().join("db");
        seed_offset_keys(&sled_path, 8);
        let f = fence();
        let store = FjallManifoldStore::open(root.path().join("store"), f).unwrap();
        ManifoldStore::commit(
            &store,
            &[KvOp::Put {
                key: StoreFamily::StoreMeta.key(b"sled_migrate/cursor"),
                value: b"not-a-cursor".to_vec(),
            }],
            f,
        )
        .unwrap();
        let err = migrate_sled_db(&store, f, &sled_path, 1).unwrap_err();
        match err {
            CatalogError::Codec(_) | CatalogError::Io(_) => {}
            other => panic!("corrupt cursor must fail closed, got {other:?}"),
        }
    }

    #[test]
    fn sled_migrate_lost_cursor_starts_over_idempotent() {
        let root = tempfile::tempdir().unwrap();
        let sled_path = root.path().join("db");
        seed_offset_keys(&sled_path, 80);
        let f = fence();
        let store = FjallManifoldStore::open(root.path().join("store"), f).unwrap();
        match migrate_sled_db_step(&store, f, &sled_path, 1).unwrap() {
            MigrateStatus::InProgress { .. } => {}
            other => panic!("expected in-progress, got {other:?}"),
        }
        ManifoldStore::commit(
            &store,
            &[
                KvOp::Put {
                    key: StoreFamily::Offsets.key(b"live"),
                    value: b"ingest".to_vec(),
                },
                KvOp::Delete {
                    key: StoreFamily::StoreMeta.key(b"sled_migrate/cursor"),
                },
            ],
            f,
        )
        .unwrap();
        match migrate_sled_db(&store, f, &sled_path, 1).unwrap() {
            MigrateStatus::Complete { .. } => {}
            other => panic!("expected complete, got {other:?}"),
        }
        assert_eq!(
            ManifoldStoreRead::get(&store, &StoreFamily::Offsets.key(b"k079"))
                .unwrap()
                .as_deref(),
            Some(b"v79".as_slice())
        );
        assert_eq!(
            ManifoldStoreRead::get(&store, &StoreFamily::Offsets.key(b"live"))
                .unwrap()
                .as_deref(),
            Some(b"ingest".as_slice()),
            "live ingest keys not in sled must survive a lost-cursor rescan"
        );
    }
}
