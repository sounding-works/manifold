//! One SoT for Manifold Store uses and failures. Every live backend MUST pass.

use std::sync::Arc;

use mfd_identity::{CatalogEpoch, NodeId};

use crate::error::CatalogError;
use crate::kv::{KvOp, ManifoldStore, ManifoldStoreRead, StoreFamily};
use crate::row::CatalogFence;
use crate::store::WalCatalogStore;

const FAMILIES: [StoreFamily; 6] = [
    StoreFamily::StoreMeta,
    StoreFamily::Catalog,
    StoreFamily::Offsets,
    StoreFamily::StreamState,
    StoreFamily::Schema,
    StoreFamily::Journal,
];

/// WAL catalog PutCond plus every KV family use and in-process failure.
pub fn assert_mfd_store_full<T>(store: &T, fence: CatalogFence)
where
    T: ManifoldStore + WalCatalogStore,
{
    crate::conformance::assert_wal_catalog_conformance(store, fence);
    assert_mfd_store_conformance(store, fence);
    assert_stale_fence_rejected(
        store,
        fence,
        CatalogFence {
            owner: NodeId::generate(),
            epoch: CatalogEpoch::new(99),
        },
    );
}

pub fn assert_mfd_store_conformance(store: &dyn ManifoldStore, fence: CatalogFence) {
    every_family_roundtrip(store, fence);
    empty_commit_is_ok(store, fence);
    atomic_multi_family_commit(store, fence);
    mixed_put_and_delete_same_txn(store, fence);
    stream_state_cursor_and_measures_same_txn(store, fence);
    schema_prefix_pagination(store, fence);
    family_prefix_isolation(store, fence);
    query_prefix_past_end_is_empty(store, fence);
    delete_missing_is_ok(store, fence);
    reader_pin(store, fence);
    pin_prefix_isolation(store, fence);
    flush_durable_keeps_committed(store, fence);
    no_leases_family(store);
}

pub fn assert_stale_fence_rejected(
    store: &dyn ManifoldStore,
    good: CatalogFence,
    stale: CatalogFence,
) {
    let err = store
        .commit(
            &[KvOp::Put {
                key: StoreFamily::Offsets.key(b"fenced"),
                value: b"x".to_vec(),
            }],
            stale,
        )
        .unwrap_err();
    assert_eq!(err, CatalogError::Fenced);
    store
        .commit(
            &[KvOp::Put {
                key: StoreFamily::Offsets.key(b"fenced"),
                value: b"ok".to_vec(),
            }],
            good,
        )
        .unwrap();
}

/// Drop+reopen, second writer, extra reader. Memory is process-lifetime and skips this.
pub fn assert_mfd_store_durable<W, S, R>(
    mut open_writer: W,
    mut try_second_writer: S,
    mut open_reader: R,
    fence: CatalogFence,
) where
    W: FnMut() -> Box<dyn ManifoldStore>,
    S: FnMut() -> Result<Box<dyn ManifoldStore>, CatalogError>,
    R: FnMut() -> Result<Arc<dyn ManifoldStoreRead>, CatalogError>,
{
    let key = StoreFamily::Offsets.key(b"durable-reopen");
    {
        let store = open_writer();
        store
            .commit(
                &[KvOp::Put {
                    key: key.clone(),
                    value: b"one".to_vec(),
                }],
                fence,
            )
            .unwrap();
        store.flush_durable().unwrap();
    }
    let writer = open_writer();
    assert_eq!(
        writer.get(&key).unwrap().as_deref(),
        Some(b"one".as_slice())
    );

    let reader = open_reader().expect("extra reader after flush_durable");
    assert_eq!(
        reader.get(&key).unwrap().as_deref(),
        Some(b"one".as_slice())
    );

    match try_second_writer() {
        Ok(second) => {
            let commit_err = writer.commit(
                &[KvOp::Put {
                    key: key.clone(),
                    value: b"stale".to_vec(),
                }],
                fence,
            );
            let flush_err = writer.flush_durable();
            assert!(
                matches!(commit_err, Err(CatalogError::Fenced))
                    || matches!(flush_err, Err(CatalogError::Fenced)),
                "second writer must fence the previous writer, commit={commit_err:?} flush={flush_err:?}"
            );
            second
                .commit(
                    &[KvOp::Put {
                        key: key.clone(),
                        value: b"two".to_vec(),
                    }],
                    fence,
                )
                .unwrap();
            second.flush_durable().unwrap();
        }
        Err(CatalogError::Fenced | CatalogError::Io(_)) => {}
        Err(err) => panic!("second writer must fail closed, got {err}"),
    }
}

fn empty_commit_is_ok(store: &dyn ManifoldStore, fence: CatalogFence) {
    store.commit(&[], fence).unwrap();
}

fn mixed_put_and_delete_same_txn(store: &dyn ManifoldStore, fence: CatalogFence) {
    let keep = StoreFamily::Offsets.key(b"suite-keep");
    let drop = StoreFamily::Offsets.key(b"suite-drop");
    store
        .commit(
            &[
                KvOp::Put {
                    key: keep.clone(),
                    value: b"keep-v1".to_vec(),
                },
                KvOp::Put {
                    key: drop.clone(),
                    value: b"drop-v1".to_vec(),
                },
            ],
            fence,
        )
        .unwrap();
    store
        .commit(
            &[
                KvOp::Put {
                    key: keep.clone(),
                    value: b"keep-v2".to_vec(),
                },
                KvOp::Delete { key: drop.clone() },
            ],
            fence,
        )
        .unwrap();
    assert_eq!(
        store.get(&keep).unwrap().as_deref(),
        Some(b"keep-v2".as_slice())
    );
    assert!(store.get(&drop).unwrap().is_none());
}

fn every_family_roundtrip(store: &dyn ManifoldStore, fence: CatalogFence) {
    for family in FAMILIES {
        let key = family.key(b"suite-roundtrip");
        store
            .commit(
                &[KvOp::Put {
                    key: key.clone(),
                    value: b"v1".to_vec(),
                }],
                fence,
            )
            .unwrap();
        assert_eq!(store.get(&key).unwrap().as_deref(), Some(b"v1".as_slice()));
        store
            .commit(
                &[KvOp::Put {
                    key: key.clone(),
                    value: b"v2".to_vec(),
                }],
                fence,
            )
            .unwrap();
        assert_eq!(store.get(&key).unwrap().as_deref(), Some(b"v2".as_slice()));
        store
            .commit(&[KvOp::Delete { key: key.clone() }], fence)
            .unwrap();
        assert!(store.get(&key).unwrap().is_none());
    }
}

fn atomic_multi_family_commit(store: &dyn ManifoldStore, fence: CatalogFence) {
    let ops: Vec<KvOp> = FAMILIES
        .iter()
        .map(|family| KvOp::Put {
            key: family.key(b"suite-atomic"),
            value: b"together".to_vec(),
        })
        .collect();
    store.commit(&ops, fence).unwrap();
    for family in FAMILIES {
        assert_eq!(
            store.get(&family.key(b"suite-atomic")).unwrap().as_deref(),
            Some(b"together".as_slice()),
            "{family:?} missing from atomic commit"
        );
    }
}

fn stream_state_cursor_and_measures_same_txn(store: &dyn ManifoldStore, fence: CatalogFence) {
    let cursor = StoreFamily::StreamState.key(b"mv/cursor");
    let measure = StoreFamily::StreamState.key(b"mv/measure");
    store
        .commit(
            &[
                KvOp::Put {
                    key: cursor.clone(),
                    value: b"c1".to_vec(),
                },
                KvOp::Put {
                    key: measure.clone(),
                    value: b"m1".to_vec(),
                },
            ],
            fence,
        )
        .unwrap();
    let pin = store.pin().unwrap();
    store
        .commit(
            &[KvOp::Put {
                key: cursor.clone(),
                value: b"c2".to_vec(),
            }],
            fence,
        )
        .unwrap();
    assert_eq!(pin.get(&cursor).unwrap().as_deref(), Some(b"c1".as_slice()));
    assert_eq!(
        pin.get(&measure).unwrap().as_deref(),
        Some(b"m1".as_slice())
    );
    assert_eq!(
        store.get(&cursor).unwrap().as_deref(),
        Some(b"c2".as_slice())
    );
}

fn schema_prefix_pagination(store: &dyn ManifoldStore, fence: CatalogFence) {
    let ops: Vec<KvOp> = (0..8)
        .map(|i| KvOp::Put {
            key: StoreFamily::Schema.key(format!("p/node/{i:02}").as_bytes()),
            value: vec![i],
        })
        .collect();
    store.commit(&ops, fence).unwrap();
    let page = store
        .query_prefix(StoreFamily::Schema.prefix(), None, 3)
        .unwrap();
    assert_eq!(page.len(), 3);
    assert!(page
        .iter()
        .all(|(k, _)| k.starts_with(StoreFamily::Schema.prefix())));
    let next = store
        .query_prefix(StoreFamily::Schema.prefix(), Some(&page[2].0), 3)
        .unwrap();
    assert_eq!(next.len(), 3);
    assert!(next[0].0 > page[2].0);
    let rest = store
        .query_prefix(StoreFamily::Schema.prefix(), Some(&next[2].0), 32)
        .unwrap();
    assert!(rest.iter().all(|(k, _)| k > &next[2].0));
}

fn family_prefix_isolation(store: &dyn ManifoldStore, fence: CatalogFence) {
    store
        .commit(
            &[
                KvOp::Put {
                    key: StoreFamily::Offsets.key(b"same-rest"),
                    value: b"off".to_vec(),
                },
                KvOp::Put {
                    key: StoreFamily::Journal.key(b"same-rest"),
                    value: b"jnl".to_vec(),
                },
            ],
            fence,
        )
        .unwrap();
    let offsets = store
        .query_prefix(StoreFamily::Offsets.prefix(), None, 64)
        .unwrap();
    assert!(offsets
        .iter()
        .all(|(k, _)| k.starts_with(StoreFamily::Offsets.prefix())));
    assert!(offsets
        .iter()
        .any(|(k, v)| { k == &StoreFamily::Offsets.key(b"same-rest") && v.as_slice() == b"off" }));
    assert!(offsets
        .iter()
        .all(|(k, _)| !k.starts_with(StoreFamily::Journal.prefix())));
}

fn query_prefix_past_end_is_empty(store: &dyn ManifoldStore, fence: CatalogFence) {
    let key = StoreFamily::Journal.key(b"suite-last");
    store
        .commit(
            &[KvOp::Put {
                key: key.clone(),
                value: b"end".to_vec(),
            }],
            fence,
        )
        .unwrap();
    let empty = store
        .query_prefix(StoreFamily::Journal.prefix(), Some(&key), 8)
        .unwrap();
    assert!(
        empty
            .iter()
            .all(|(k, _)| k.starts_with(StoreFamily::Journal.prefix()) && k > &key),
        "exclusive after must not return the cursor key"
    );
}

fn delete_missing_is_ok(store: &dyn ManifoldStore, fence: CatalogFence) {
    store
        .commit(
            &[KvOp::Delete {
                key: StoreFamily::Journal.key(b"never-written"),
            }],
            fence,
        )
        .unwrap();
    assert!(store
        .get(&StoreFamily::Journal.key(b"never-written"))
        .unwrap()
        .is_none());
}

fn reader_pin(store: &dyn ManifoldStore, fence: CatalogFence) {
    let key = StoreFamily::StoreMeta.key(b"pin-demo");
    store
        .commit(
            &[KvOp::Put {
                key: key.clone(),
                value: b"before".to_vec(),
            }],
            fence,
        )
        .unwrap();
    let pin = store.pin().unwrap();
    store
        .commit(
            &[KvOp::Put {
                key: key.clone(),
                value: b"after".to_vec(),
            }],
            fence,
        )
        .unwrap();
    assert_eq!(
        pin.get(&key).unwrap().as_deref(),
        Some(b"before".as_slice())
    );
    assert_eq!(
        store.get(&key).unwrap().as_deref(),
        Some(b"after".as_slice())
    );
}

fn pin_prefix_isolation(store: &dyn ManifoldStore, fence: CatalogFence) {
    let before = StoreFamily::Schema.key(b"pin/before");
    store
        .commit(
            &[KvOp::Put {
                key: before.clone(),
                value: b"seen".to_vec(),
            }],
            fence,
        )
        .unwrap();
    let pin = store.pin().unwrap();
    store
        .commit(
            &[KvOp::Put {
                key: StoreFamily::Schema.key(b"pin/after"),
                value: b"hidden".to_vec(),
            }],
            fence,
        )
        .unwrap();
    let pinned = pin
        .query_prefix(StoreFamily::Schema.prefix(), None, 64)
        .unwrap();
    assert!(pinned
        .iter()
        .any(|(k, v)| k == &before && v.as_slice() == b"seen"));
    assert!(pinned
        .iter()
        .all(|(k, _)| k != &StoreFamily::Schema.key(b"pin/after")));
}

fn flush_durable_keeps_committed(store: &dyn ManifoldStore, fence: CatalogFence) {
    let key = StoreFamily::Catalog.key(b"suite-flush");
    store
        .commit(
            &[KvOp::Put {
                key: key.clone(),
                value: b"durable".to_vec(),
            }],
            fence,
        )
        .unwrap();
    store.flush_durable().unwrap();
    assert_eq!(
        store.get(&key).unwrap().as_deref(),
        Some(b"durable".as_slice())
    );
}

fn no_leases_family(store: &dyn ManifoldStoreRead) {
    let page = store.query_prefix(b"leases/", None, 8).unwrap();
    assert!(
        page.is_empty(),
        "Manifold Store must not grow a leases family, got {page:?}"
    );
}
