pub mod append_source_runtime;
pub mod prefetch;
pub mod progress;
pub mod protocol;
pub mod runtime_main;
pub mod sdk;
pub mod sink_idempotency;
pub mod sink_runtime_entry;
pub mod snapshot;
pub mod snapshot_builder;
pub mod source_sync;
pub mod wire;

pub use crate::prefetch::ByteBoundedPrefetch;
pub use crate::source_sync::{
    collect_open_list_keys, load_checkpoint_payload, offset_validation_entry,
    partition_already_closed, source_payload_task, store_checkpoint_payload,
    submit_payload_batch_groups, submit_payload_batch_groups_durable, submit_payload_batches,
    submit_payload_batches_durable, validate_offset_key,
};
pub use mfd_core::buffer::*;
pub use mfd_core::ingest_work::{
    storage_namespace, storage_partition, IngestBatch, ThroughputMetrics,
};
pub use mfd_core::plugins::source_sync::{
    DurableBatchAck, OffsetValidationEntry, PayloadAck, PayloadSubmissionBatch, SourcePayloadTask,
    SourceSyncContext,
};
pub use mfd_core::RUNNING;
pub use mfd_core::{
    buffer, converters, discover, helpers, ingest, lineage, metrics, plugins, serdes, wal_slice_ref,
};
pub use mfd_plugin_macros::ManifoldConfig;

pub mod partition_time {
    pub use mfd_core::ingest::partition_time::*;
}
pub mod deadletter {
    pub use mfd_core::ingest::deadletter::*;
}

pub fn take_row_count_batch<T>(current: &mut Vec<T>, cap: usize) -> Option<Vec<T>> {
    if current.len() >= cap {
        Some(std::mem::take(current))
    } else {
        None
    }
}

#[cfg(test)]
mod take_row_count_batch_tests {
    #[test]
    fn take_row_count_batch_splits_at_cap() {
        let mut rows = vec![1, 2];
        let full = super::take_row_count_batch(&mut rows, 2).unwrap();
        assert_eq!(full, vec![1, 2]);
        assert!(rows.is_empty());
        assert!(super::take_row_count_batch(&mut rows, 2).is_none());
    }
}

#[macro_export]
macro_rules! declare_sink_spec {
    (@spec $spec:ident, $capability:path, $support:ty, $alter:expr) => {
        const _: () = {
            assert!(!$capability.grouping_support.is_none());
            assert!($capability
                .grouping_support
                .equals(<$support as $crate::plugins::SinkWriteSupport>::GROUPING));
            assert!($capability
                .retry_semantics
                .equals(<$support as $crate::plugins::SinkWriteSupport>::RETRY));
            assert!(
                $capability.grouping_support.is_none()
                    || !$capability.retry_semantics.requires_idempotent_replay()
                    || <$support as $crate::plugins::SinkWriteSupport>::CAN_RETURN_ALREADY_APPLIED
            );
            assert!(
                $capability.grouping_support.is_none()
                    || <$support as $crate::plugins::SinkWriteSupport>::BOUNDED_GROUPED_STREAM
            );
            assert!(
                !$capability.retry_semantics.grouped_writes_are_exact_once()
                    || <$support as $crate::plugins::SinkWriteSupport>::EXACT_ONCE_ALLOWED
            );
        };

        pub struct $spec;

        impl $crate::plugins::SinkSpec for $spec {
            const NAME: &'static str = $capability.name;
            const CAPABILITY: $crate::plugins::cdc::SinkCapability = $capability;
            type WriteSupport = $support;
            const ALTER_SUPPORT: $crate::plugins::AlterSupport = $alter;
        }
    };
    ($spec:ident, $plugin:ty, $capability:path, $support:ty) => {
        $crate::declare_sink_spec!(
            @spec $spec,
            $capability,
            $support,
            $crate::plugins::AlterSupport::Unsupported
        );

        impl $crate::plugins::HasSinkSpec for $plugin {
            type Spec = $spec;
        }
    };
    ($spec:ident, $plugin:ty, $capability:path, $support:ty, $alter:expr) => {
        $crate::declare_sink_spec!(@spec $spec, $capability, $support, $alter);

        impl $crate::plugins::HasSinkSpec for $plugin {
            type Spec = $spec;
        }
    };
    // Spec only: for plugins whose writer type already implements `HasSinkSpec<Spec = S>`.
    ($spec:ident, $capability:path, $support:ty) => {
        $crate::declare_sink_spec!(
            @spec $spec,
            $capability,
            $support,
            $crate::plugins::AlterSupport::Unsupported
        );
    };
    ($spec:ident, $capability:path, $support:ty, alter = $alter:expr) => {
        $crate::declare_sink_spec!(@spec $spec, $capability, $support, $alter);
    };
}
