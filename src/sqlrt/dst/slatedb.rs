//! DST: SlateDB Manifold Store sibling of the fjall store cells (RFC 0002 S3).

use mfd_wal_catalog::{
    CatalogError, CatalogFence, KvOp, ManifoldStore, ManifoldStoreRead, SlateDbManifoldStore,
    SlateDbReadStore, StoreFamily, StoreObjectOpts,
};

fn file_uri(root: &std::path::Path) -> String {
    format!("file://{}/slatedb", root.display())
}

fn open_writer(uri: &str, fence: CatalogFence) -> SlateDbManifoldStore {
    SlateDbManifoldStore::open_uri(uri, &StoreObjectOpts::default(), fence).unwrap()
}

#[test]
fn i_slatedb_write_drop_reopen_reads() {
    let root = tempfile::tempdir().unwrap();
    let uri = file_uri(root.path());
    let f = CatalogFence::local();
    let key = StoreFamily::Offsets.key(b"ns-part");
    {
        let store = open_writer(&uri, f);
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
    let store = open_writer(&uri, f);
    assert_eq!(
        ManifoldStoreRead::get(&store, &key).unwrap().as_deref(),
        Some(b"one".as_slice())
    );
}

#[test]
fn i_slatedb_second_writer_is_fenced() {
    let root = tempfile::tempdir().unwrap();
    let uri = file_uri(root.path());
    let f = CatalogFence::local();
    let first = open_writer(&uri, f);
    ManifoldStore::commit(
        &first,
        &[KvOp::Put {
            key: StoreFamily::Offsets.key(b"k"),
            value: b"a".to_vec(),
        }],
        f,
    )
    .unwrap();
    match SlateDbManifoldStore::open_uri(&uri, &StoreObjectOpts::default(), f) {
        Ok(second) => {
            let commit_err = ManifoldStore::commit(
                &first,
                &[KvOp::Put {
                    key: StoreFamily::Offsets.key(b"k"),
                    value: b"stale".to_vec(),
                }],
                f,
            );
            let flush_err = ManifoldStore::flush_durable(&first);
            assert!(
                matches!(commit_err, Err(CatalogError::Fenced))
                    || matches!(flush_err, Err(CatalogError::Fenced)),
                "second open must fence the previous writer, commit={commit_err:?} flush={flush_err:?}"
            );
            ManifoldStore::commit(
                &second,
                &[KvOp::Put {
                    key: StoreFamily::Offsets.key(b"k"),
                    value: b"ok".to_vec(),
                }],
                f,
            )
            .unwrap();
        }
        Err(err) => {
            assert!(
                matches!(err, CatalogError::Fenced | CatalogError::Io(_)),
                "{err}"
            );
        }
    }
}

#[test]
fn i_slatedb_pin_isolation() {
    let root = tempfile::tempdir().unwrap();
    let f = CatalogFence::local();
    let store = open_writer(&file_uri(root.path()), f);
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
fn i_slatedb_flush_durable_visible_to_new_reader() {
    let root = tempfile::tempdir().unwrap();
    let uri = file_uri(root.path());
    let f = CatalogFence::local();
    let key = StoreFamily::Catalog.key(b"wal#seq");
    {
        let writer = open_writer(&uri, f);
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
    let reader = SlateDbReadStore::open_uri(&uri, &StoreObjectOpts::default()).unwrap();
    assert_eq!(
        ManifoldStoreRead::get(&reader, &key).unwrap().as_deref(),
        Some(b"v1".as_slice())
    );
}
