//! One Manifold Store trait. Families share this KV. Live impls: memory, fjall, and slatedb.

use std::sync::Arc;

use crate::error::CatalogError;
use crate::row::CatalogFence;

pub const STORE_FORMAT_VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StoreFamily {
    StoreMeta,
    Catalog,
    Offsets,
    StreamState,
    Schema,
    Journal,
}

impl StoreFamily {
    pub fn prefix(self) -> &'static [u8] {
        match self {
            Self::StoreMeta => b"store_meta/",
            Self::Catalog => b"catalog/",
            Self::Offsets => b"offsets/",
            Self::StreamState => b"stream_state/",
            Self::Schema => b"schema/",
            Self::Journal => b"journal/",
        }
    }

    pub fn key(self, rest: &[u8]) -> Vec<u8> {
        let mut out = self.prefix().to_vec();
        out.extend_from_slice(rest);
        out
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum KvOp {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

pub trait ManifoldStoreRead: Send + Sync {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, CatalogError>;
    fn query_prefix(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, CatalogError>;
}

pub trait ManifoldStore: ManifoldStoreRead {
    fn commit(&self, ops: &[KvOp], fence: CatalogFence) -> Result<(), CatalogError>;
    fn flush_durable(&self) -> Result<(), CatalogError>;
    fn pin(&self) -> Result<Arc<dyn ManifoldStoreRead>, CatalogError>;
}

pub fn family_rest<'a>(family: StoreFamily, key: &'a [u8]) -> Option<&'a [u8]> {
    key.strip_prefix(family.prefix())
}

/// Leftover `wal#slice#` catalog keys are not a live type. Fail closed.
pub fn reject_leftover_slice_keys(store: &dyn ManifoldStoreRead) -> Result<(), CatalogError> {
    let prefix = StoreFamily::Catalog.key(b"wal#slice#");
    let hits = store.query_prefix(&prefix, None, 1)?;
    if let Some((key, _)) = hits.first() {
        let path = String::from_utf8_lossy(key);
        return Err(CatalogError::Io(format!(
            "{path} is not supported; delete or re-discover"
        )));
    }
    Ok(())
}

impl<T: ManifoldStoreRead + ?Sized> ManifoldStoreRead for Arc<T> {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, CatalogError> {
        (**self).get(key)
    }

    fn query_prefix(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, CatalogError> {
        (**self).query_prefix(prefix, after, limit)
    }
}

impl<T: ManifoldStore + ?Sized> ManifoldStore for Arc<T> {
    fn commit(&self, ops: &[KvOp], fence: CatalogFence) -> Result<(), CatalogError> {
        (**self).commit(ops, fence)
    }

    fn flush_durable(&self) -> Result<(), CatalogError> {
        (**self).flush_durable()
    }

    fn pin(&self) -> Result<Arc<dyn ManifoldStoreRead>, CatalogError> {
        (**self).pin()
    }
}
