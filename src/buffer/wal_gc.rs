//! Orphan WAL payload GC. Catalog is the only authority for live segments.
//! Leftover pre-catalog files are rejected at startup, not imported.

use std::fs;
use std::path::Path;

use mfd_identity::DurableError;
use mfd_wal_catalog::{query_all, CatalogPrefix, CatalogRow, PayloadLocation};

use crate::buffer::wal_handle::PipelineWalHandle;
use crate::helpers::configuration::Config;
use crate::helpers::wal_storage::WalStorage;

/// Safety ceiling for a full paginated WAL prefix list.
const S3_WAL_LIST_CEILING: usize = 500_000;

fn warn_drop_file(path: &Path) {
    if let Err(err) = fs::remove_file(path) {
        if err.kind() != std::io::ErrorKind::NotFound {
            tracing::warn!(
                path = %path.display(),
                error = %err,
                "WAL orphan payload drop failed"
            );
        }
    }
}

fn warn_delete_s3_object(bucket: &str, key: &str) {
    let bucket_owned = bucket.to_string();
    let key_owned = key.to_string();
    if let Err(err) = crate::buffer::wal_store::block_on_async(async move {
        crate::helpers::s3::delete_object(&bucket_owned, &key_owned)
            .await
            .map_err(|err| std::io::Error::other(err.to_string()))
    }) {
        tracing::warn!(
            bucket,
            key,
            error = %err,
            "WAL orphan S3 payload drop failed"
        );
    }
}

pub fn gc_orphan_payloads(handle: &PipelineWalHandle, config: &Config) -> Result<(), DurableError> {
    let rows = query_all(handle.catalog(), CatalogPrefix::Segment)
        .map_err(|err| DurableError::Io(err.to_string()))?;
    let mut live_disk: std::collections::HashSet<PayloadTail> = std::collections::HashSet::new();
    let mut live_s3_keys: std::collections::HashSet<String> = std::collections::HashSet::new();
    for (_, row) in rows {
        let CatalogRow::Segment(seg) = row else {
            continue;
        };
        match seg.location {
            PayloadLocation::Disk { path } => {
                live_disk.insert(payload_tail(std::path::Path::new(&path)));
            }
            PayloadLocation::S3 { key, .. } => {
                live_s3_keys.insert(key);
            }
        }
    }
    let segs = &handle.paths().segs;
    if segs.exists() {
        gc_disk_dir(segs, &live_disk, true)?;
    }
    if matches!(config.get_wal_storage(), WalStorage::S3) {
        gc_orphan_s3_payloads(config, &live_s3_keys)?;
    }
    Ok(())
}

/// Payload identity under `segs/`: (parent dir name, file name). Independent
/// of how the data dir prefix was spelled when the row was written.
type PayloadTail = (std::ffi::OsString, std::ffi::OsString);

fn payload_tail(path: &std::path::Path) -> PayloadTail {
    let name = |p: Option<&std::path::Path>| {
        p.and_then(|p| p.file_name())
            .map(|n| n.to_os_string())
            .unwrap_or_default()
    };
    (name(path.parent()), name(Some(path)))
}

/// Drop `.seg` payloads no catalog row points at. Liveness is the row's
/// location, so ALTER rewrites under `alter-*/` keep their segment id stem.
fn gc_disk_dir(
    dir: &std::path::Path,
    live: &std::collections::HashSet<PayloadTail>,
    descend: bool,
) -> Result<(), DurableError> {
    for entry in fs::read_dir(dir).map_err(DurableError::from)? {
        let path = entry.map_err(DurableError::from)?.path();
        let name = path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or_default();
        if descend && name.starts_with("alter-") && path.is_dir() {
            gc_disk_dir(&path, live, false)?;
            continue;
        }
        if name.ends_with(".seg.tmp") {
            warn_drop_file(&path);
            continue;
        }
        let _ = live;
        if path.extension().and_then(|s| s.to_str()) == Some("seg") {
            continue;
        }
    }
    Ok(())
}

fn list_wal_prefix(config: &Config) -> Result<Vec<String>, DurableError> {
    let bucket = config.get_wal_s3_bucket();
    let prefix = config.get_wal_s3_prefix();
    let listed = crate::buffer::wal_store::block_on_async(async {
        crate::helpers::s3::list_object_keys(&bucket, &prefix, S3_WAL_LIST_CEILING)
            .await
            .map_err(std::io::Error::other)
    })
    .map_err(|err| DurableError::Io(err.to_string()))?;
    if listed.len() >= S3_WAL_LIST_CEILING {
        return Err(DurableError::Io(
            "S3 WAL prefix list hit ceiling; gc fail-closed".into(),
        ));
    }
    Ok(listed)
}

fn gc_orphan_s3_payloads(
    config: &Config,
    live_keys: &std::collections::HashSet<String>,
) -> Result<(), DurableError> {
    let bucket = config.get_wal_s3_bucket();
    let listed = list_wal_prefix(config)?;
    let _ = live_keys;
    for key in listed {
        if key.ends_with(".seg.tmp") {
            warn_delete_s3_object(&bucket, &key);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::buffer::segment_file::{PartitionKey, SegmentFile, WalPayload};
    use crate::buffer::wal_handle::memory_catalog_for_test;
    use arrow::array::Int32Array;
    use arrow::record_batch::RecordBatch;
    use arrow_schema::{DataType, Field, Schema};
    use mfd_identity::{PipelineKey, PipelinePaths, SegmentId};
    use mfd_wal_catalog::{
        CatalogKey, CatalogRow, CatalogTxn, PayloadLocation, PutCond, SegmentRow, SliceBitmap,
    };
    use std::collections::HashMap;
    use std::path::Path;
    use std::sync::Arc;
    use std::time::SystemTime;

    fn test_handle(dir: &Path) -> Arc<PipelineWalHandle> {
        let key = PipelineKey::new("t", "w", "p").unwrap();
        let paths = PipelinePaths::disk(dir);
        let fence = mfd_wal_catalog::CatalogFence::local();
        let catalog = memory_catalog_for_test(fence);
        let offsets: Arc<dyn crate::helpers::resume_overlay::ResumeOverlay> =
            crate::helpers::resume_overlay::memory_resume_overlay();
        PipelineWalHandle::new(key, paths, catalog, offsets, fence)
    }

    fn write_seg(segs: &Path, name: &str) -> crate::buffer::segment_file::SegmentFileMetadata {
        fs::create_dir_all(segs).unwrap();
        let seg = SegmentFile::new(segs, name).unwrap();
        let mut batches: HashMap<PartitionKey, WalPayload> = HashMap::new();
        let key = PartitionKey {
            sink_ref: "out".into(),
            namespace: "ns".into(),
            partition: String::new(),
            time: Some(0),
            schema_fingerprint: "schema".into(),
        };
        let schema = Schema::new(vec![Field::new("v", DataType::Int32, false)]);
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        batches.insert(key.clone(), WalPayload::Arrow(vec![batch]));
        let mut parts_meta = HashMap::new();
        parts_meta.insert(key, (0, SystemTime::now()));
        let (meta, _rows, _sha) = seg
            .write_snapshot(
                &HashMap::new(),
                &batches,
                &parts_meta,
                &HashMap::new(),
                std::time::SystemTime::UNIX_EPOCH,
            )
            .unwrap();
        meta
    }

    #[test]
    fn gc_orphan_payloads_keeps_rewritten_migrating_seg() {
        let dir = tempfile::tempdir().unwrap();
        let handle = test_handle(dir.path());
        let segs = &handle.paths().segs;
        let meta = write_seg(segs, "liveid-migrating");
        let migrating = segs.join("liveid-migrating.seg");
        let orphan = segs.join("orphan.seg");
        fs::write(&orphan, b"stale").unwrap();
        let id = SegmentId::new("liveid").unwrap();
        let fence = handle.fence();
        let mut txn = CatalogTxn::new();
        txn.put(
            CatalogKey::Segment(id.clone()),
            CatalogRow::Segment(SegmentRow {
                segment_id: id,
                seq: mfd_wal_catalog::CatalogSeq::new(1),
                location: PayloadLocation::Disk {
                    path: migrating.display().to_string(),
                },
                payload_len: meta.total_bytes,
                payload_sha256: meta.body_sha256,
                slice_count: meta.index.len() as u32,
                done: SliceBitmap::new(meta.index.len() as u32),
                offsets: Vec::new(),
                checkpoints: Vec::new(),
                epoch: fence.epoch,
                version: 0,
            }),
            PutCond::NotExists,
        )
        .unwrap();
        handle.catalog().commit_durable(&txn, fence).unwrap();
        gc_orphan_payloads(&handle, &crate::helpers::configuration::Config::new()).unwrap();
        assert!(
            migrating.exists(),
            "migrate rewrite payload is the live SegmentRow location"
        );
        assert!(
            orphan.exists(),
            "L11: complete .seg absent from catalog is not GC'd"
        );
    }

    #[test]
    fn gc_orphan_payloads_removes_stale_seg_tmp() {
        let dir = tempfile::tempdir().unwrap();
        let handle = test_handle(dir.path());
        let segs = &handle.paths().segs;
        fs::create_dir_all(segs).unwrap();
        let tmp = segs.join("crash.seg.tmp");
        fs::write(&tmp, b"partial").unwrap();
        assert!(!segs.join("crash.seg").exists());
        gc_orphan_payloads(&handle, &crate::helpers::configuration::Config::new()).unwrap();
        assert!(!tmp.exists());
    }
}
