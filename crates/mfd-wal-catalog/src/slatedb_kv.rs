//! SlateDB `ManifoldStore` / `ManifoldStoreRead`. Callers MUST NOT name `slatedb::Db`.

use std::future::Future;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use object_store::ObjectStore;
use slatedb::object_store::memory::InMemory;
use slatedb::{CloseReason, Db, DbReadOps, DbReader, DbSnapshot, ErrorKind, WriteBatch};

use crate::error::CatalogError;
use crate::key::{CatalogKey, CatalogPrefix};
use crate::kv::{KvOp, ManifoldStore, ManifoldStoreRead};
use crate::memory_kv::{catalog_commit, catalog_delete_prefix, catalog_get, catalog_query_prefix};
use crate::row::{CatalogFence, CatalogRow};
use crate::store::{WalCatalogRead, WalCatalogStore};
use crate::store_uri::{StoreLocation, StoreObjectOpts};
use crate::txn::CatalogTxn;

const MAX_KV_BYTES: usize = u32::MAX as usize;

fn store_runtime() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        let workers = std::thread::available_parallelism()
            .map(|n| n.get().clamp(2, 4))
            .unwrap_or(2);
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers)
            .enable_all()
            .thread_name("mfd-slatedb")
            .build()
            .expect("slatedb store runtime")
    })
}

fn block_on_store<T: Send>(fut: impl Future<Output = T> + Send) -> T {
    if std::thread::current()
        .name()
        .is_some_and(|name| name.starts_with("mfd-slatedb"))
    {
        panic!("nested block_on on the SlateDB runtime is fail-closed (RFC 0002 S9)");
    }
    let handle = store_runtime().handle().clone();
    match tokio::runtime::Handle::try_current() {
        Ok(_) => std::thread::scope(|scope| {
            scope
                .spawn(|| handle.block_on(fut))
                .join()
                .expect("slatedb worker")
        }),
        Err(_) => handle.block_on(fut),
    }
}

fn map_slate(err: slatedb::Error) -> CatalogError {
    match err.kind() {
        ErrorKind::Closed(CloseReason::Fenced) => CatalogError::Fenced,
        _ => CatalogError::Io(err.to_string()),
    }
}

fn reject_kv_size(key: &[u8], value: Option<&[u8]>) -> Result<(), CatalogError> {
    if key.is_empty() {
        return Err(CatalogError::Io(
            "Manifold Store key must not be empty".into(),
        ));
    }
    if key.len() > MAX_KV_BYTES {
        return Err(CatalogError::Io(
            "Manifold Store key exceeds SlateDB u32 ceiling".into(),
        ));
    }
    if let Some(value) = value {
        if value.len() > MAX_KV_BYTES {
            return Err(CatalogError::Io(
                "Manifold Store value exceeds SlateDB u32 ceiling".into(),
            ));
        }
    }
    Ok(())
}

async fn kv_get<R: DbReadOps + Sync>(
    reader: &R,
    key: &[u8],
) -> Result<Option<Vec<u8>>, CatalogError> {
    match reader.get(key).await.map_err(map_slate)? {
        Some(value) => Ok(Some(value.to_vec())),
        None => Ok(None),
    }
}

async fn kv_prefix<R: DbReadOps + Sync>(
    reader: &R,
    prefix: &[u8],
    after: Option<&[u8]>,
    limit: usize,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>, CatalogError> {
    let mut iter = reader.scan_prefix(prefix, ..).await.map_err(map_slate)?;
    let mut out = Vec::new();
    while let Some(kv) = iter.next().await.map_err(map_slate)? {
        if let Some(after) = after {
            if kv.key.as_ref() <= after {
                continue;
            }
        }
        out.push((kv.key.to_vec(), kv.value.to_vec()));
        if out.len() >= limit {
            break;
        }
    }
    Ok(out)
}

struct SlateDbInner {
    db: Arc<Db>,
    fence: CatalogFence,
}

impl Drop for SlateDbInner {
    fn drop(&mut self) {
        // Close off the caller thread. `Handle::try_current` / `thread::scope`
        // touch tokio TLS and panic if this Drop runs while LIVE_KV TLS is
        // being destroyed at thread exit.
        let db = Arc::clone(&self.db);
        let handle = store_runtime().handle().clone();
        if let Ok(join) = std::thread::Builder::new()
            .name("mfd-slatedb-close".into())
            .spawn(move || handle.block_on(async move { db.close().await }))
        {
            let _ = join.join();
        }
    }
}

#[derive(Clone)]
pub struct SlateDbManifoldStore {
    inner: Arc<SlateDbInner>,
}

impl SlateDbManifoldStore {
    pub fn open(
        object_store: Arc<dyn ObjectStore>,
        prefix: impl AsRef<str>,
        fence: CatalogFence,
    ) -> Result<Self, CatalogError> {
        let prefix = prefix.as_ref();
        if prefix.is_empty() {
            return Err(CatalogError::Io(
                "SlateDB Store prefix must not be empty".into(),
            ));
        }
        let prefix = prefix.to_string();
        let db = block_on_store(async move { Db::open(prefix, object_store).await })
            .map_err(map_slate)?;
        Ok(Self {
            inner: Arc::new(SlateDbInner {
                db: Arc::new(db),
                fence,
            }),
        })
    }

    pub fn open_memory(prefix: &str, fence: CatalogFence) -> Result<Self, CatalogError> {
        Self::open(Arc::new(InMemory::new()), prefix, fence)
    }

    pub fn open_location(
        loc: &StoreLocation,
        opts: &StoreObjectOpts,
        fence: CatalogFence,
    ) -> Result<Self, CatalogError> {
        let object_store = loc.object_store(opts)?;
        Self::open(object_store, &loc.db_path(), fence)
    }

    pub fn open_uri(
        uri: &str,
        opts: &StoreObjectOpts,
        fence: CatalogFence,
    ) -> Result<Self, CatalogError> {
        let loc = StoreLocation::parse(uri)?;
        Self::open_location(&loc, opts, fence)
    }

    fn check_fence(&self, fence: CatalogFence) -> Result<(), CatalogError> {
        let owned = self.inner.fence;
        if owned.owner == fence.owner && owned.epoch == fence.epoch {
            Ok(())
        } else {
            Err(CatalogError::Fenced)
        }
    }
}

/// Shared in-process object store so DST can reopen / second-write without naming `object_store`.
pub struct SlateDbMemoryBackend {
    object_store: Arc<dyn ObjectStore>,
    prefix: String,
}

impl SlateDbMemoryBackend {
    pub fn new(prefix: impl Into<String>) -> Self {
        Self {
            object_store: Arc::new(InMemory::new()),
            prefix: prefix.into(),
        }
    }

    pub fn open(&self, fence: CatalogFence) -> Result<SlateDbManifoldStore, CatalogError> {
        SlateDbManifoldStore::open(Arc::clone(&self.object_store), &self.prefix, fence)
    }

    pub fn open_reader(&self) -> Result<SlateDbReadStore, CatalogError> {
        SlateDbReadStore::open(Arc::clone(&self.object_store), &self.prefix)
    }
}

pub struct SlateDbReadStore {
    reader: DbReader,
}

impl SlateDbReadStore {
    pub fn open(
        object_store: Arc<dyn ObjectStore>,
        prefix: impl AsRef<str>,
    ) -> Result<Self, CatalogError> {
        let prefix = prefix.as_ref();
        if prefix.is_empty() {
            return Err(CatalogError::Io(
                "SlateDB Store prefix must not be empty".into(),
            ));
        }
        let prefix = prefix.to_string();
        let reader =
            block_on_store(async move { DbReader::builder(prefix, object_store).build().await })
                .map_err(map_slate)?;
        Ok(Self { reader })
    }

    pub fn open_location(
        loc: &StoreLocation,
        opts: &StoreObjectOpts,
    ) -> Result<Self, CatalogError> {
        let object_store = loc.object_store(opts)?;
        Self::open(object_store, &loc.db_path())
    }

    pub fn open_uri(uri: &str, opts: &StoreObjectOpts) -> Result<Self, CatalogError> {
        let loc = StoreLocation::parse(uri)?;
        Self::open_location(&loc, opts)
    }
}

struct SlateDbPin {
    snapshot: Arc<DbSnapshot>,
}

impl ManifoldStoreRead for SlateDbPin {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, CatalogError> {
        let snapshot = Arc::clone(&self.snapshot);
        let key = key.to_vec();
        block_on_store(async move { kv_get(snapshot.as_ref(), &key).await })
    }

    fn query_prefix(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, CatalogError> {
        let snapshot = Arc::clone(&self.snapshot);
        let prefix = prefix.to_vec();
        let after = after.map(Bytes::copy_from_slice);
        block_on_store(async move {
            kv_prefix(snapshot.as_ref(), &prefix, after.as_deref(), limit).await
        })
    }
}

impl ManifoldStoreRead for SlateDbReadStore {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, CatalogError> {
        let key = key.to_vec();
        block_on_store(async { kv_get(&self.reader, &key).await })
    }

    fn query_prefix(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, CatalogError> {
        let prefix = prefix.to_vec();
        let after = after.map(Bytes::copy_from_slice);
        block_on_store(async { kv_prefix(&self.reader, &prefix, after.as_deref(), limit).await })
    }
}

impl ManifoldStoreRead for SlateDbManifoldStore {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, CatalogError> {
        let db = Arc::clone(&self.inner.db);
        let key = key.to_vec();
        block_on_store(async move { kv_get(db.as_ref(), &key).await })
    }

    fn query_prefix(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, CatalogError> {
        let db = Arc::clone(&self.inner.db);
        let prefix = prefix.to_vec();
        let after = after.map(Bytes::copy_from_slice);
        block_on_store(
            async move { kv_prefix(db.as_ref(), &prefix, after.as_deref(), limit).await },
        )
    }
}

impl ManifoldStore for SlateDbManifoldStore {
    fn commit(&self, ops: &[KvOp], fence: CatalogFence) -> Result<(), CatalogError> {
        self.check_fence(fence)?;
        if ops.is_empty() {
            return Ok(());
        }
        let mut batch = WriteBatch::new();
        for op in ops {
            match op {
                KvOp::Put { key, value } => {
                    reject_kv_size(key, Some(value))?;
                    batch.put(key, value);
                }
                KvOp::Delete { key } => {
                    reject_kv_size(key, None)?;
                    batch.delete(key);
                }
            }
        }
        let db = Arc::clone(&self.inner.db);
        block_on_store(async move { db.write(batch).await.map(|_| ()).map_err(map_slate) })
    }

    fn flush_durable(&self) -> Result<(), CatalogError> {
        let db = Arc::clone(&self.inner.db);
        block_on_store(async move { db.flush().await.map_err(map_slate) })
    }

    fn pin(&self) -> Result<Arc<dyn ManifoldStoreRead>, CatalogError> {
        let snapshot = self.inner.db.snapshot().map_err(map_slate)?;
        Ok(Arc::new(SlateDbPin { snapshot }))
    }
}

impl WalCatalogRead for SlateDbManifoldStore {
    fn get(&self, key: &CatalogKey) -> Result<Option<CatalogRow>, CatalogError> {
        catalog_get(self, key)
    }

    fn query_prefix(
        &self,
        prefix: CatalogPrefix,
        after: Option<&CatalogKey>,
        limit: usize,
    ) -> Result<Vec<(CatalogKey, CatalogRow)>, CatalogError> {
        catalog_query_prefix(self, prefix, after, limit)
    }

    fn catalog_sk_prefix_occupied(&self, sk_prefix: &str) -> Result<bool, CatalogError> {
        crate::memory_kv::catalog_sk_prefix_occupied(self, sk_prefix)
    }
}

impl WalCatalogStore for SlateDbManifoldStore {
    fn commit(&self, txn: &CatalogTxn, fence: CatalogFence) -> Result<(), CatalogError> {
        catalog_commit(self, txn, fence)
    }

    fn delete_prefix(
        &self,
        prefix: CatalogPrefix,
        fence: CatalogFence,
    ) -> Result<(), CatalogError> {
        catalog_delete_prefix(self, prefix, fence)
    }

    fn flush_durable(&self) -> Result<(), CatalogError> {
        ManifoldStore::flush_durable(self)
    }
}

impl WalCatalogRead for SlateDbReadStore {
    fn get(&self, key: &CatalogKey) -> Result<Option<CatalogRow>, CatalogError> {
        catalog_get(self, key)
    }

    fn query_prefix(
        &self,
        prefix: CatalogPrefix,
        after: Option<&CatalogKey>,
        limit: usize,
    ) -> Result<Vec<(CatalogKey, CatalogRow)>, CatalogError> {
        catalog_query_prefix(self, prefix, after, limit)
    }

    fn catalog_sk_prefix_occupied(&self, sk_prefix: &str) -> Result<bool, CatalogError> {
        crate::memory_kv::catalog_sk_prefix_occupied(self, sk_prefix)
    }
}
