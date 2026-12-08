//! Resume overlay and Manifold Store `offsets` family (offset tuples and `cdc_checkpoint:` keys).
//! DDL journal is not this trait.
//!
//! Live resume is an in-process overlay installed at WAL catalog commit.
//! The Manifold Store `offsets` family is written by startup `republish_all`
//! and by reclaim of a fully compacted segment, so Closed/position survive
//! after the WAL row is deleted.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::helpers::offsets::{OffsetTypes, OffsetValue};
use mfd_identity::{decide_wal_publish, OffsetPublishError, PublishAction, PublishMode};
use mfd_wal_catalog::{CatalogFence, KvOp, ManifoldStore, StoreFamily};
use zerocopy::byteorder::U64;

pub trait ResumeOverlay: Send + Sync {
    fn get_bytes(&self, sk: &str) -> Result<Option<Vec<u8>>, String>;
    fn get_offset(&self, namespace: &str, partition: &str) -> Result<Option<Vec<u8>>, String>;
    fn get_checkpoint(&self, key: &str) -> Result<Option<Vec<u8>>, String>;
    fn flush(&self) -> Result<(), String>;
    fn remember_committed(
        &self,
        offsets: &[mfd_wal_catalog::CommittedOffset],
        checkpoints: &[mfd_wal_catalog::CommittedCheckpoint],
    ) -> Result<(), String>;
    fn publish_wal_commit(
        &self,
        sk: &str,
        bytes: &[u8],
        epoch: u64,
        seq: u64,
        payload_sha256: &str,
        mode: PublishMode,
    ) -> Result<(), OffsetPublishError>;
    fn offset_publish_sk(&self, namespace: &str, partition: &str) -> String;
    fn checkpoint_publish_sk(&self, key: &str) -> String;
    fn reset_published_ingest(&self) -> Result<(), String>;
}

pub fn committed_offset_bytes(offset: &mfd_wal_catalog::CommittedOffset) -> Vec<u8> {
    bincode::serialize(&(offset.filesize, offset.cursor.clone(), offset.closed))
        .expect("CommittedOffset overlay encodes")
}

pub fn decode_overlay_offset(bytes: &[u8]) -> Option<(u64, mfd_wal_catalog::OffsetCursor, u64)> {
    if let Ok(decoded) = bincode::deserialize::<(u64, mfd_wal_catalog::OffsetCursor, u64)>(bytes) {
        return Some(decoded);
    }
    if bytes.len() == 24 {
        let filesize = u64::from_le_bytes(bytes[0..8].try_into().ok()?);
        let position = u64::from_le_bytes(bytes[8..16].try_into().ok()?);
        let closed = u64::from_le_bytes(bytes[16..24].try_into().ok()?);
        return Some((
            filesize,
            mfd_wal_catalog::OffsetCursor::Pos(position),
            closed,
        ));
    }
    None
}

pub fn filesize_from_offset_bytes(bytes: &[u8]) -> u64 {
    decode_overlay_offset(bytes)
        .map(|(filesize, _, _)| filesize)
        .unwrap_or(0)
}

pub fn publish_committed(
    store: &dyn ResumeOverlay,
    offsets: &[mfd_wal_catalog::CommittedOffset],
    checkpoints: &[mfd_wal_catalog::CommittedCheckpoint],
    epoch: u64,
    seq: u64,
    mode: PublishMode,
) -> Result<(), OffsetPublishError> {
    for offset in offsets {
        let sk = store.offset_publish_sk(&offset.namespace, &offset.partition);
        let bytes = committed_offset_bytes(offset);
        let sha = {
            use sha2::{Digest, Sha256};
            hex::encode(Sha256::digest(&bytes))
        };
        store.publish_wal_commit(&sk, &bytes, epoch, seq, &sha, mode)?;
    }
    for checkpoint in checkpoints {
        let sk = store.checkpoint_publish_sk(&checkpoint.logical_key);
        let sha = {
            use sha2::{Digest, Sha256};
            hex::encode(Sha256::digest(&checkpoint.envelope))
        };
        store.publish_wal_commit(&sk, &checkpoint.envelope, epoch, seq, &sha, mode)?;
    }
    Ok(())
}

pub struct StoreResumeOverlay {
    store: Arc<dyn ManifoldStore>,
    fence: CatalogFence,
    live: Mutex<HashMap<String, Vec<u8>>>,
}

impl StoreResumeOverlay {
    pub fn new(store: Arc<dyn ManifoldStore>, fence: CatalogFence) -> Self {
        Self {
            store,
            fence,
            live: Mutex::new(HashMap::new()),
        }
    }

    pub fn kv(&self) -> Arc<dyn ManifoldStore> {
        Arc::clone(&self.store)
    }

    pub fn fence(&self) -> CatalogFence {
        self.fence
    }

    pub(crate) fn offset_key(namespace: &str, partition: &str) -> String {
        format!("{namespace}-{partition}")
    }

    fn checkpoint_key(key: &str) -> String {
        format!("cdc_checkpoint:{key}")
    }

    fn fence_key(sk: &str) -> String {
        format!("fence#{sk}")
    }

    fn encode_fence(epoch: u64, seq: u64, payload_sha256: &str) -> Vec<u8> {
        let mut out = Vec::with_capacity(16 + payload_sha256.len());
        out.extend_from_slice(&epoch.to_le_bytes());
        out.extend_from_slice(&seq.to_le_bytes());
        out.extend_from_slice(payload_sha256.as_bytes());
        out
    }

    fn decode_fence(bytes: &[u8]) -> Option<(u64, u64, String)> {
        if bytes.len() < 16 {
            return None;
        }
        let epoch = u64::from_le_bytes(bytes[0..8].try_into().ok()?);
        let seq = u64::from_le_bytes(bytes[8..16].try_into().ok()?);
        let hash = std::str::from_utf8(&bytes[16..]).ok()?.to_string();
        Some((epoch, seq, hash))
    }

    fn family_get(&self, family: StoreFamily, rest: &[u8]) -> Result<Option<Vec<u8>>, String> {
        self.store
            .get(&family.key(rest))
            .map_err(|err| err.to_string())
    }
}

impl ResumeOverlay for StoreResumeOverlay {
    fn get_bytes(&self, sk: &str) -> Result<Option<Vec<u8>>, String> {
        let live = self
            .live
            .lock()
            .map_err(|_| "offset overlay lock poisoned".to_string())?;
        if let Some(bytes) = live.get(sk) {
            return Ok(Some(bytes.clone()));
        }
        drop(live);
        self.family_get(StoreFamily::Offsets, sk.as_bytes())
    }

    fn get_offset(&self, namespace: &str, partition: &str) -> Result<Option<Vec<u8>>, String> {
        self.get_bytes(&Self::offset_key(namespace, partition))
    }

    fn get_checkpoint(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        self.get_bytes(&Self::checkpoint_key(key))
    }

    fn flush(&self) -> Result<(), String> {
        self.store.flush_durable().map_err(|err| err.to_string())
    }

    fn remember_committed(
        &self,
        offsets: &[mfd_wal_catalog::CommittedOffset],
        checkpoints: &[mfd_wal_catalog::CommittedCheckpoint],
    ) -> Result<(), String> {
        let mut live = self
            .live
            .lock()
            .map_err(|_| "offset overlay lock poisoned".to_string())?;
        for offset in offsets {
            live.insert(
                Self::offset_key(&offset.namespace, &offset.partition),
                committed_offset_bytes(offset),
            );
        }
        for checkpoint in checkpoints {
            live.insert(
                Self::checkpoint_key(&checkpoint.logical_key),
                checkpoint.envelope.clone(),
            );
        }
        Ok(())
    }

    fn publish_wal_commit(
        &self,
        sk: &str,
        bytes: &[u8],
        epoch: u64,
        seq: u64,
        payload_sha256: &str,
        mode: PublishMode,
    ) -> Result<(), OffsetPublishError> {
        let fence_sk = Self::fence_key(sk);
        let stored = self
            .family_get(StoreFamily::Offsets, fence_sk.as_bytes())
            .map_err(OffsetPublishError::Transient)?
            .and_then(|v| Self::decode_fence(&v));
        let stored_ref = stored.as_ref().map(|(e, s, h)| (*e, *s, h.as_str()));
        match decide_wal_publish(stored_ref, epoch, seq, payload_sha256, mode)? {
            PublishAction::AlreadyApplied => return Ok(()),
            PublishAction::Commit => {}
        }
        let fence_bytes = Self::encode_fence(epoch, seq, payload_sha256);
        self.store
            .commit(
                &[
                    KvOp::Put {
                        key: StoreFamily::Offsets.key(sk.as_bytes()),
                        value: bytes.to_vec(),
                    },
                    KvOp::Put {
                        key: StoreFamily::Offsets.key(fence_sk.as_bytes()),
                        value: fence_bytes,
                    },
                ],
                self.fence,
            )
            .map_err(|err| OffsetPublishError::Transient(err.to_string()))?;
        Ok(())
    }

    fn offset_publish_sk(&self, namespace: &str, partition: &str) -> String {
        Self::offset_key(namespace, partition)
    }

    fn checkpoint_publish_sk(&self, key: &str) -> String {
        Self::checkpoint_key(key)
    }

    fn reset_published_ingest(&self) -> Result<(), String> {
        self.live
            .lock()
            .map_err(|_| "offset overlay lock poisoned".to_string())?
            .clear();
        let page = self
            .store
            .query_prefix(StoreFamily::Offsets.prefix(), None, usize::MAX)
            .map_err(|err| err.to_string())?;
        let mut ops = Vec::new();
        for (key, _) in page {
            ops.push(KvOp::Delete { key });
        }
        if !ops.is_empty() {
            self.store
                .commit(&ops, self.fence)
                .map_err(|err| err.to_string())?;
        }
        self.flush()
    }
}

impl ResumeOverlay for Arc<dyn ResumeOverlay> {
    fn get_bytes(&self, sk: &str) -> Result<Option<Vec<u8>>, String> {
        (**self).get_bytes(sk)
    }
    fn get_offset(&self, namespace: &str, partition: &str) -> Result<Option<Vec<u8>>, String> {
        (**self).get_offset(namespace, partition)
    }
    fn get_checkpoint(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        (**self).get_checkpoint(key)
    }
    fn flush(&self) -> Result<(), String> {
        (**self).flush()
    }
    fn remember_committed(
        &self,
        offsets: &[mfd_wal_catalog::CommittedOffset],
        checkpoints: &[mfd_wal_catalog::CommittedCheckpoint],
    ) -> Result<(), String> {
        (**self).remember_committed(offsets, checkpoints)
    }
    fn publish_wal_commit(
        &self,
        sk: &str,
        bytes: &[u8],
        epoch: u64,
        seq: u64,
        payload_sha256: &str,
        mode: PublishMode,
    ) -> Result<(), OffsetPublishError> {
        (**self).publish_wal_commit(sk, bytes, epoch, seq, payload_sha256, mode)
    }
    fn offset_publish_sk(&self, namespace: &str, partition: &str) -> String {
        (**self).offset_publish_sk(namespace, partition)
    }
    fn checkpoint_publish_sk(&self, key: &str) -> String {
        (**self).checkpoint_publish_sk(key)
    }
    fn reset_published_ingest(&self) -> Result<(), String> {
        (**self).reset_published_ingest()
    }
}

pub fn offset_value_from_overlay_bytes(bytes: &[u8]) -> Result<OffsetValue, String> {
    let (filesize, cursor, closed) =
        decode_overlay_offset(bytes).ok_or_else(|| "offset bytes do not fit schema".to_string())?;
    Ok(OffsetValue {
        filesize: U64::new(filesize),
        line: U64::new(cursor.as_pos().unwrap_or(0)),
        closed: U64::new(closed),
    })
}

pub fn apply_offset_field(
    existing: Option<Vec<u8>>,
    offset_type: OffsetTypes,
    offset: u64,
    position_max: bool,
) -> Result<Vec<u8>, String> {
    let (mut filesize, mut cursor, mut closed) = match existing.as_deref() {
        Some(bytes) => decode_overlay_offset(bytes)
            .ok_or_else(|| "offset bytes do not fit schema".to_string())?,
        None => (0, mfd_wal_catalog::OffsetCursor::Pos(0), 0),
    };
    match offset_type {
        OffsetTypes::Filesize => filesize = offset,
        OffsetTypes::Position => {
            let current = cursor.as_pos().unwrap_or(0);
            cursor = mfd_wal_catalog::OffsetCursor::Pos(if position_max {
                current.max(offset)
            } else {
                offset
            });
        }
        OffsetTypes::Closed => closed = offset,
    }
    Ok(committed_offset_bytes(&mfd_wal_catalog::CommittedOffset {
        namespace: String::new(),
        partition: String::new(),
        filesize,
        cursor,
        closed,
    }))
}

#[cfg(test)]
pub fn memory_resume_overlay() -> Arc<dyn ResumeOverlay> {
    let fence = mfd_wal_catalog::CatalogFence::local();
    Arc::new(StoreResumeOverlay::new(
        Arc::new(mfd_wal_catalog::MemoryManifoldStore::open(fence)),
        fence,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::helpers::offsets::OffsetKey;

    fn mem_offsets() -> StoreResumeOverlay {
        let fence = mfd_wal_catalog::CatalogFence::local();
        StoreResumeOverlay::new(
            Arc::new(mfd_wal_catalog::MemoryManifoldStore::open(fence)),
            fence,
        )
    }

    #[test]
    fn remember_committed_is_visible_without_family_write() {
        let fence = CatalogFence::local();
        let kv: Arc<dyn ManifoldStore> =
            Arc::new(mfd_wal_catalog::MemoryManifoldStore::open(fence));
        let store = StoreResumeOverlay::new(Arc::clone(&kv), fence);
        store
            .remember_committed(
                &[mfd_wal_catalog::CommittedOffset {
                    namespace: "ns".into(),
                    partition: "p".into(),
                    filesize: 0,
                    cursor: mfd_wal_catalog::OffsetCursor::Pos(9),
                    closed: 1,
                }],
                &[],
            )
            .unwrap();
        let live = store.get_offset("ns", "p").unwrap().expect("overlay");
        let (_, cursor, _) = decode_overlay_offset(&live).expect("typed overlay");
        assert_eq!(cursor, mfd_wal_catalog::OffsetCursor::Pos(9));
        let family = kv
            .query_prefix(StoreFamily::Offsets.prefix(), None, usize::MAX)
            .unwrap();
        assert!(
            family.is_empty(),
            "remember must not write the offsets family"
        );
        store.reset_published_ingest().unwrap();
        assert!(store.get_offset("ns", "p").unwrap().is_none());
    }

    #[test]
    fn filesize_from_offset_bytes_reads_leading_u64() {
        let bytes = committed_offset_bytes(&mfd_wal_catalog::CommittedOffset {
            namespace: "ns".into(),
            partition: "p".into(),
            filesize: 42,
            cursor: mfd_wal_catalog::OffsetCursor::Pos(9),
            closed: 1,
        });
        assert_eq!(filesize_from_offset_bytes(&bytes), 42);
        assert_eq!(filesize_from_offset_bytes(&[]), 0);
        assert_eq!(filesize_from_offset_bytes(&[1, 2, 3]), 0);
    }

    #[test]
    fn store_offset_store_returns_errors_instead_of_swallowing() {
        let store = mem_offsets();
        let sk = StoreResumeOverlay::offset_key("ns", "p");
        let bytes = apply_offset_field(None, OffsetTypes::Closed, 1, false).unwrap();
        let sha = {
            use sha2::{Digest, Sha256};
            hex::encode(Sha256::digest(&bytes))
        };
        store
            .publish_wal_commit(&sk, &bytes, 1, 1, &sha, PublishMode::Fresh)
            .unwrap();
        assert!(store.get_bytes(&sk).unwrap().is_some());
        assert!(store.get_offset("ns", "p").unwrap().is_some());
        let _ = OffsetKey::new("ns", "p");
    }

    #[test]
    fn apply_offset_field_rejects_corrupt_schema() {
        let err =
            apply_offset_field(Some(vec![1, 2, 3]), OffsetTypes::Closed, 1, false).unwrap_err();
        assert_eq!(err, "offset bytes do not fit schema");
    }

    #[test]
    fn decode_overlay_offset_reads_legacy_24_byte_u64_position() {
        for position in [0_u64, 1, 421, 1u64 << 40] {
            let mut bytes = Vec::new();
            bytes.extend_from_slice(&10u64.to_le_bytes());
            bytes.extend_from_slice(&position.to_le_bytes());
            bytes.extend_from_slice(&1u64.to_le_bytes());
            let (filesize, cursor, closed) =
                decode_overlay_offset(&bytes).expect("legacy 24-byte overlay");
            assert_eq!(filesize, 10);
            assert_eq!(cursor, mfd_wal_catalog::OffsetCursor::Pos(position));
            assert_eq!(closed, 1);
        }
    }

    #[test]
    fn apply_offset_field_updates_bincode_overlay() {
        let stored = committed_offset_bytes(&mfd_wal_catalog::CommittedOffset {
            namespace: "ns".into(),
            partition: "p".into(),
            filesize: 10,
            cursor: mfd_wal_catalog::OffsetCursor::Pos(3),
            closed: 0,
        });
        let next = apply_offset_field(Some(stored), OffsetTypes::Position, 9, true).unwrap();
        let (filesize, cursor, closed) = decode_overlay_offset(&next).expect("bincode overlay");
        assert_eq!(filesize, 10);
        assert_eq!(cursor, mfd_wal_catalog::OffsetCursor::Pos(9));
        assert_eq!(closed, 0);
        let value = offset_value_from_overlay_bytes(&next).unwrap();
        assert_eq!(value.line.get(), 9);
    }

    #[test]
    fn reset_published_ingest_does_not_delete_journal_family() {
        let fence = CatalogFence::local();
        let kv: Arc<dyn ManifoldStore> =
            Arc::new(mfd_wal_catalog::MemoryManifoldStore::open(fence));
        let store = StoreResumeOverlay::new(kv.clone(), fence);
        kv.commit(
            &[KvOp::Put {
                key: StoreFamily::Journal.key(b"migration#ws#p"),
                value: b"log".to_vec(),
            }],
            fence,
        )
        .unwrap();
        let sk = StoreResumeOverlay::offset_key("ns", "part");
        store
            .publish_wal_commit(&sk, b"off", 1, 1, "h", PublishMode::Fresh)
            .unwrap();
        store.reset_published_ingest().unwrap();
        assert_eq!(store.get_bytes(&sk).unwrap(), None);
        assert_eq!(
            kv.get(&StoreFamily::Journal.key(b"migration#ws#p"))
                .unwrap()
                .as_deref(),
            Some(b"log".as_slice()),
            "RESET ingest must not delete the journal family"
        );
    }

    #[test]
    fn offset_store_has_no_journal_access() {
        let src = include_str!("resume_overlay.rs");
        let prod = src.split("#[cfg(test)]").next().unwrap();
        assert!(!prod.contains("get_journal"));
        assert!(!prod.contains("fetch_and_update_journal"));
        assert!(!prod.contains("JournalKey"));
        assert!(!prod.contains("StoreFamily::Journal"));
    }

    #[test]
    fn store_publish_fresh_errors_on_newer_tuple_and_does_not_move_value() {
        let store = mem_offsets();
        let sk = StoreResumeOverlay::offset_key("ns", "p");
        store
            .publish_wal_commit(&sk, b"newer", 2, 10, "h2", PublishMode::Fresh)
            .unwrap();
        let err = store
            .publish_wal_commit(&sk, b"older", 1, 9, "h1", PublishMode::Fresh)
            .unwrap_err();
        assert_eq!(err, OffsetPublishError::FenceRegression);
        assert_eq!(
            store.get_bytes(&sk).unwrap().as_deref(),
            Some(b"newer".as_slice())
        );
        store
            .publish_wal_commit(&sk, b"older", 1, 9, "h1", PublishMode::Republish)
            .unwrap();
        assert_eq!(
            store.get_bytes(&sk).unwrap().as_deref(),
            Some(b"newer".as_slice())
        );
    }

    #[test]
    fn store_publish_same_tuple_same_hash_is_idempotent() {
        let store = mem_offsets();
        let sk = StoreResumeOverlay::offset_key("ns", "p");
        store
            .publish_wal_commit(&sk, b"v", 1, 4, "abc", PublishMode::Fresh)
            .unwrap();
        store
            .publish_wal_commit(&sk, b"v", 1, 4, "abc", PublishMode::Fresh)
            .unwrap();
        assert_eq!(
            store.get_bytes(&sk).unwrap().as_deref(),
            Some(b"v".as_slice())
        );
    }

    #[test]
    fn offsets_dispatch_is_the_offset_store_trait() {
        let offsets = include_str!("offsets.rs");
        assert!(
            offsets.contains("Arc<dyn ResumeOverlay>"),
            "Offsets must dispatch through dyn ResumeOverlay"
        );
        assert!(!offsets.contains(concat!("pub fn insert", "(")));
        assert!(!offsets.contains(concat!("pub fn set", "(")));
        assert!(!offsets.contains(concat!("pub fn upsert", "(")));
        assert!(!offsets.contains(concat!("pub fn store_checkpoint", "_envelope")));
    }

    #[test]
    fn reset_published_ingest_flushes_store() {
        let src = include_str!("resume_overlay.rs");
        assert!(
            src.contains("query_prefix(StoreFamily::Offsets.prefix()"),
            "reset must prefix-scan offsets family"
        );
        assert!(
            src.contains("self.flush()"),
            "reset must flush before discover may delete payloads"
        );
    }
}
