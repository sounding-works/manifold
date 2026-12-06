//! Store object URI: scheme, bucket/path, prefix isolation (S6).

use std::path::{Path, PathBuf};
use std::sync::Arc;

use object_store::aws::AmazonS3Builder;
use object_store::local::LocalFileSystem;
use object_store::ObjectStore;

use crate::error::CatalogError;

/// Product location for a SlateDB Store. `file://` is still kind slatedb (S13).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StoreLocation {
    File { root: PathBuf },
    S3 { bucket: String, prefix: String },
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StoreObjectOpts {
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub path_style: Option<bool>,
}

impl StoreLocation {
    pub fn parse(uri: &str) -> Result<Self, CatalogError> {
        let uri = uri.trim();
        if uri.is_empty() {
            return Err(CatalogError::Io("mfd.store.uri must not be empty".into()));
        }
        if let Some(rest) = uri.strip_prefix("file://") {
            let path = if rest.starts_with('/') {
                PathBuf::from(rest)
            } else if let Some(stripped) = rest.strip_prefix("localhost") {
                PathBuf::from(stripped)
            } else {
                return Err(CatalogError::Io(format!(
                    "mfd.store.uri file:// must be an absolute path, got {uri}"
                )));
            };
            if path.as_os_str().is_empty() || path == Path::new("/") {
                return Err(CatalogError::Io(
                    "mfd.store.uri file:// must name a directory, not filesystem root".into(),
                ));
            }
            return Ok(Self::File { root: path });
        }
        let rest = uri
            .strip_prefix("s3://")
            .or_else(|| uri.strip_prefix("s3a://"))
            .ok_or_else(|| {
                CatalogError::Io(format!("mfd.store.uri must be file:// or s3://, got {uri}"))
            })?;
        let (bucket, prefix) = match rest.split_once('/') {
            Some((bucket, prefix)) => (bucket, prefix),
            None => (rest, ""),
        };
        if bucket.is_empty() {
            return Err(CatalogError::Io(
                "mfd.store.uri s3:// needs a bucket".into(),
            ));
        }
        Ok(Self::S3 {
            bucket: bucket.to_string(),
            prefix: trim_slashes(prefix).to_string(),
        })
    }

    pub fn db_path(&self) -> String {
        match self {
            Self::File { .. } => "db".to_string(),
            Self::S3 { prefix, .. } if prefix.is_empty() => "db".to_string(),
            Self::S3 { prefix, .. } => prefix.clone(),
        }
    }

    pub fn is_file(&self) -> bool {
        matches!(self, Self::File { .. })
    }

    pub fn object_store(
        &self,
        opts: &StoreObjectOpts,
    ) -> Result<Arc<dyn ObjectStore>, CatalogError> {
        match self {
            Self::File { root } => {
                std::fs::create_dir_all(root).map_err(|err| CatalogError::Io(err.to_string()))?;
                let fs = LocalFileSystem::new_with_prefix(root)
                    .map_err(|err| CatalogError::Io(err.to_string()))?;
                Ok(Arc::new(fs))
            }
            Self::S3 { bucket, .. } => {
                let mut builder = AmazonS3Builder::from_env().with_bucket_name(bucket);
                if let Some(endpoint) = opts.endpoint.as_deref() {
                    builder = builder.with_endpoint(endpoint);
                }
                if let Some(region) = opts.region.as_deref() {
                    builder = builder.with_region(region);
                }
                if opts.path_style.unwrap_or(false) {
                    builder = builder.with_virtual_hosted_style_request(false);
                }
                if opts
                    .endpoint
                    .as_deref()
                    .is_some_and(|ep| ep.starts_with("http://"))
                {
                    builder = builder.with_allow_http(true);
                }
                let store = builder
                    .build()
                    .map_err(|err| CatalogError::Io(err.to_string()))?;
                Ok(Arc::new(store))
            }
        }
    }
}

/// True when `a` and `b` are the same object prefix or one nests under the other.
pub fn object_prefixes_clash(a: &str, b: &str) -> bool {
    let a = trim_slashes(a);
    let b = trim_slashes(b);
    if a.is_empty() || b.is_empty() {
        return !a.is_empty() || !b.is_empty();
    }
    a == b || a.starts_with(&format!("{b}/")) || b.starts_with(&format!("{a}/"))
}

/// Store prefix vs WAL `{tenant}/{workspace}/{pipeline}/segments` on the same bucket.
pub fn store_clashes_with_wal_prefix(store: &StoreLocation, wal_prefix: &str) -> bool {
    match store {
        StoreLocation::File { .. } => false,
        StoreLocation::S3 { prefix, .. } => object_prefixes_clash(prefix, wal_prefix),
    }
}

/// Store URI vs an Iceberg/lake warehouse URI. Same bucket+nested prefix is illegal.
/// Bucket-root warehouse (`s3://bucket`) sharing the bucket is legal (S6).
pub fn store_clashes_with_warehouse(store: &StoreLocation, warehouse: &str) -> bool {
    let Ok(wh) = StoreLocation::parse(warehouse) else {
        return false;
    };
    match (store, &wh) {
        (StoreLocation::File { root: a }, StoreLocation::File { root: b }) => {
            path_nests(a, b) || path_nests(b, a)
        }
        (
            StoreLocation::S3 {
                bucket: sb,
                prefix: sp,
            },
            StoreLocation::S3 {
                bucket: wb,
                prefix: wp,
            },
        ) if sb == wb => {
            if wp.is_empty() {
                false
            } else {
                object_prefixes_clash(sp, wp)
            }
        }
        _ => false,
    }
}

/// Iceberg warehouse vs WAL `…/segments/` on the same object keyspace.
pub fn warehouse_clashes_with_wal_prefix(warehouse: &str, wal_prefix: &str) -> bool {
    let Ok(wh) = StoreLocation::parse(warehouse) else {
        return false;
    };
    match wh {
        StoreLocation::File { .. } => false,
        StoreLocation::S3 { prefix, .. } => {
            if prefix.is_empty() {
                false
            } else {
                object_prefixes_clash(&prefix, wal_prefix)
            }
        }
    }
}

fn trim_slashes(s: &str) -> &str {
    s.trim().trim_matches('/')
}

fn path_nests(a: &Path, b: &Path) -> bool {
    a == b || a.starts_with(b)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_s3_and_file_uris() {
        assert_eq!(
            StoreLocation::parse("s3://acme-mfd-store/tenants/acme/prod").unwrap(),
            StoreLocation::S3 {
                bucket: "acme-mfd-store".into(),
                prefix: "tenants/acme/prod".into(),
            }
        );
        assert_eq!(
            StoreLocation::parse("file:///tmp/slatedb").unwrap(),
            StoreLocation::File {
                root: PathBuf::from("/tmp/slatedb"),
            }
        );
        assert!(StoreLocation::parse("dynamodb://t").is_err());
        assert!(StoreLocation::parse("").is_err());
        assert!(StoreLocation::parse("slatedb").is_err());
    }

    #[test]
    fn wal_prefix_clash_is_fail_closed() {
        let store = StoreLocation::parse("s3://acme/ten/ws/pipe/segments").unwrap();
        assert!(store_clashes_with_wal_prefix(
            &store,
            "ten/ws/pipe/segments"
        ));
        let nested = StoreLocation::parse("s3://acme/ten/ws/pipe/segments/catalog").unwrap();
        assert!(store_clashes_with_wal_prefix(
            &nested,
            "ten/ws/pipe/segments"
        ));
        let parent = StoreLocation::parse("s3://acme/ten/ws/pipe").unwrap();
        assert!(store_clashes_with_wal_prefix(
            &parent,
            "ten/ws/pipe/segments"
        ));
        let ok = StoreLocation::parse("s3://acme/tenants/acme/prod").unwrap();
        assert!(!store_clashes_with_wal_prefix(&ok, "ten/ws/pipe/segments"));
        let file = StoreLocation::parse("file:///tmp/slatedb").unwrap();
        assert!(!store_clashes_with_wal_prefix(
            &file,
            "ten/ws/pipe/segments"
        ));
    }

    #[test]
    fn warehouse_bucket_root_may_share_bucket() {
        let store = StoreLocation::parse("s3://lake/tenants/acme/prod").unwrap();
        assert!(!store_clashes_with_warehouse(&store, "s3://lake"));
        assert!(!warehouse_clashes_with_wal_prefix(
            "s3://lake",
            "ten/ws/pipe/segments"
        ));
        assert!(store_clashes_with_warehouse(
            &StoreLocation::parse("s3://lake/wh").unwrap(),
            "s3://lake/wh"
        ));
        assert!(warehouse_clashes_with_wal_prefix(
            "s3://wal/ten/ws/pipe/segments",
            "ten/ws/pipe/segments"
        ));
    }

    #[test]
    fn empty_prefix_vs_nested_is_a_clash() {
        assert!(object_prefixes_clash("", "ten/ws/pipe/segments"));
        assert!(!object_prefixes_clash(
            "tenants/acme/prod",
            "ten/ws/pipe/segments"
        ));
    }
}
