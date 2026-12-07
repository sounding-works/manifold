//! Rebuild catalog rows from complete WAL payloads that the indexer has not yet accepted (L5).

use std::collections::{HashMap, HashSet};
use std::fs;
use std::sync::Arc;

use mfd_identity::DurableError;
use mfd_wal_catalog::{query_all, CatalogPrefix, CatalogRow};

use crate::buffer::segment_file::SegmentFile;
use crate::buffer::wal_handle::PipelineWalHandle;
use crate::helpers::configuration::Config;
use crate::helpers::wal_storage::WalStorage;

pub async fn index_unindexed_payloads(
    handle: &Arc<PipelineWalHandle>,
    config: &Config,
) -> Result<(), DurableError> {
    match config.get_wal_storage() {
        WalStorage::Disk => index_disk(handle).await,
        WalStorage::S3 => Ok(()),
    }
}

async fn index_disk(handle: &Arc<PipelineWalHandle>) -> Result<(), DurableError> {
    let rows = query_all(handle.catalog(), CatalogPrefix::Segment)
        .map_err(|err| DurableError::Io(err.to_string()))?;
    let mut known = std::collections::HashSet::new();
    for (_, row) in rows {
        if let CatalogRow::Segment(seg) = row {
            known.insert(seg.segment_id.as_str().to_string());
        }
    }
    let segs = &handle.paths().segs;
    if !segs.exists() {
        return Ok(());
    }
    for entry in fs::read_dir(segs).map_err(DurableError::from)? {
        let path = entry.map_err(DurableError::from)?.path();
        let name = path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or_default();
        if !name.ends_with(".seg") || name.ends_with(".seg.tmp") {
            continue;
        }
        let id = name.trim_end_matches(".seg");
        if known.contains(id) {
            continue;
        }
        let bytes = fs::read(&path).map_err(DurableError::from)?;
        let sha = SegmentFile::verify_body_checksum(&bytes)
            .map_err(|err| DurableError::Io(err.to_string()))?;
        let meta = SegmentFile::read_metadata_from_bytes(&bytes)
            .map_err(|err| DurableError::Io(err.to_string()))?;
        let total_rows = meta
            .index
            .iter()
            .filter_map(|entry| entry.part_meta_summary.row_count())
            .sum();
        let result = crate::buffer::wal_store::SegmentWriteResult {
            meta: meta.clone(),
            total_rows,
            sha256: sha,
            location: crate::buffer::wal_store::SegmentWriteLocation::Disk { path: path.clone() },
        };
        handle
            .index_written_segment(id, &result, &meta.offsets, &HashMap::new(), &HashSet::new())
            .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::buffer::segment_file::{PartitionKey, WalPayload};
    use crate::buffer::wal_handle::memory_catalog_for_test;
    use crate::helpers::configuration::Config;
    use arrow::array::Int32Array;
    use arrow::record_batch::RecordBatch;
    use arrow_schema::{DataType, Field, Schema};
    use mfd_identity::{PipelineKey, PipelinePaths, SegmentId};
    use mfd_wal_catalog::{CatalogKey, CatalogRow};
    use serial_test::serial;
    use std::collections::HashMap;
    use std::time::SystemTime;

    fn test_handle(dir: &std::path::Path) -> Arc<PipelineWalHandle> {
        let key = PipelineKey::new("t", "w", "p").unwrap();
        let paths = PipelinePaths::disk(dir);
        let fence = mfd_wal_catalog::CatalogFence::local();
        let catalog = memory_catalog_for_test(fence);
        let offsets: Arc<dyn crate::helpers::resume_overlay::ResumeOverlay> =
            crate::helpers::resume_overlay::memory_resume_overlay();
        PipelineWalHandle::new(key, paths, catalog, offsets, fence)
    }

    fn one_batch() -> (
        HashMap<PartitionKey, WalPayload>,
        HashMap<PartitionKey, (u64, SystemTime)>,
        HashMap<crate::helpers::offsets::OffsetKey, u64>,
    ) {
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
        let mut batches = HashMap::new();
        batches.insert(key.clone(), WalPayload::Arrow(vec![batch]));
        let mut parts_meta = HashMap::new();
        parts_meta.insert(key, (0, SystemTime::UNIX_EPOCH));
        let mut offsets = HashMap::new();
        offsets.insert(crate::helpers::offsets::OffsetKey::new("ns", "p"), 9u64);
        (batches, parts_meta, offsets)
    }

    #[tokio::test]
    #[serial]
    async fn index_unindexed_payloads_rebuilds_catalog_from_complete_seg() {
        let dir = tempfile::tempdir().unwrap();
        let handle = test_handle(dir.path());
        let (batches, parts_meta, offsets) = one_batch();
        handle
            .persist_segment(
                "trail-seg",
                &offsets,
                &batches,
                &parts_meta,
                &HashMap::new(),
                &HashMap::new(),
                SystemTime::UNIX_EPOCH,
            )
            .await
            .unwrap();
        let id = SegmentId::new("trail-seg").unwrap();
        assert!(
            handle
                .catalog()
                .get(&CatalogKey::Segment(id.clone()))
                .unwrap()
                .is_none(),
            "ACK persist must not catalog-commit"
        );
        index_unindexed_payloads(&handle, &Config::new())
            .await
            .unwrap();
        let CatalogRow::Segment(row) = handle
            .catalog()
            .get(&CatalogKey::Segment(id.clone()))
            .unwrap()
            .expect("trailing payload must become a catalog row")
        else {
            panic!("wal#seg");
        };
        assert_eq!(row.offsets[0].cursor, mfd_wal_catalog::OffsetCursor::Pos(9));
        assert!(
            handle
                .catalog()
                .get(&CatalogKey::Index(id))
                .unwrap()
                .is_some(),
            "rebuild must put the PART slice index"
        );
    }
}
