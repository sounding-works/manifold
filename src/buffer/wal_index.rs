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
        let result = crate::buffer::wal_store::SegmentWriteResult {
            meta: meta.clone(),
            total_rows: 0,
            sha256: sha,
            location: crate::buffer::wal_store::SegmentWriteLocation::Disk { path: path.clone() },
        };
        handle
            .index_written_segment(
                id,
                &result,
                &HashMap::new(),
                &HashMap::new(),
                &HashSet::new(),
            )
            .await?;
    }
    Ok(())
}
