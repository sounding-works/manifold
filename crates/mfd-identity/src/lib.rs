//! Pipeline identity, catalog epoch, paths, and durable error types.
//!
//! Catalog epoch, pipeline identity, and WAL paths. Not writer leases.

mod error;
mod identity;
mod paths;

pub use error::{
    abort_if_catalog_poisoned, abort_if_durable_poisoned, decide_wal_publish, is_enospc,
    CatalogPoisoned, DurableError, OffsetPublishError, PathError, PublishAction, PublishMode,
};
pub use identity::{CatalogEpoch, NodeId, PipelineKey, SegmentId};
pub use paths::{encode_path_component, validate_path_component, PipelinePaths};

pub const CONTROL_FRAME_MAX_BYTES: usize = 16 * 1024 * 1024;
pub const PAYLOAD_CHUNK_BYTES: usize = 1024 * 1024;
pub const RPC_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
