use crate::buffer::compaction_progress::GroupedCompactionPhase;
use crate::buffer::wal_gc::gc_orphan_payloads;
use crate::buffer::wal_handle::memory_catalog_for_test;
use crate::helpers::offsets::{
    OffsetKey, OffsetTypes, RuntimeOffsetOperation, RuntimeOffsetRpcRequest,
};
use crate::helpers::resume_overlay::{memory_resume_overlay, StoreResumeOverlay};
use crate::ingest::exact_arrow::plan_for_namespace;
use crate::runtime_plugins::protocol::{
    HostFrame, PluginFrame, RuntimeExecutionContext, RuntimeExecutionMode,
    RuntimeSchemaRefreshRequest, RuntimeSourceConfig, SchemaDelta, SourceStartRequest,
};
use crate::runtime_plugins::wire::decode_payload;
use arrow::datatypes::{DataType, Field, Schema};
use mfd_identity::{PipelineKey, PipelinePaths};
use std::collections::HashMap;
use std::sync::Arc;

#[test]
fn a_orphan_gc() {
    let dir = tempfile::tempdir().unwrap();
    let key = PipelineKey::new("t", "w", "orphan").unwrap();
    let paths = PipelinePaths::disk(dir.path());
    let fence = mfd_wal_catalog::CatalogFence::local();
    let catalog = memory_catalog_for_test(fence);
    let offsets: Arc<dyn crate::helpers::resume_overlay::ResumeOverlay> =
        crate::helpers::resume_overlay::memory_resume_overlay();
    let handle =
        crate::buffer::wal_handle::PipelineWalHandle::new(key, paths, catalog, offsets, fence);
    std::fs::create_dir_all(handle.paths().segs.as_path()).unwrap();
    let tmp = handle.paths().segs.join("crash.seg.tmp");
    std::fs::write(&tmp, b"partial").unwrap();
    gc_orphan_payloads(&handle, &crate::helpers::configuration::Config::new()).unwrap();
    assert!(!tmp.exists(), "orphan .seg.tmp must be collected");
}

#[test]
fn a_quarantine_dir_without_handle() {
    let dir = tempfile::tempdir().unwrap();
    let key = PipelineKey::new("t", "w", "quarantine").unwrap();
    let paths = PipelinePaths::disk(dir.path());
    let fence = mfd_wal_catalog::CatalogFence::local();
    let catalog = memory_catalog_for_test(fence);
    let offsets: Arc<dyn crate::helpers::resume_overlay::ResumeOverlay> =
        crate::helpers::resume_overlay::memory_resume_overlay();
    let handle =
        crate::buffer::wal_handle::PipelineWalHandle::new(key, paths, catalog, offsets, fence);
    let qdir = handle.paths().root.join("segment_buffer/quarantine");
    std::fs::create_dir_all(&qdir).unwrap();
    assert!(qdir.ends_with("segment_buffer/quarantine"));
    assert_eq!(
        crate::buffer::wal_store::ingest_quarantine_dir(
            &crate::helpers::configuration::Config::new()
        ),
        None,
        "without a process ingest handle the quarantine dir is absent"
    );
}

fn exec_ctx() -> RuntimeExecutionContext {
    RuntimeExecutionContext {
        pipeline_name: "p".into(),
        workspace_name: "w".into(),
        data_dir: "/tmp".into(),
        execution_mode: RuntimeExecutionMode::Sync,
        output_layout: Default::default(),
        inject_fields: Default::default(),
        pipeline_type: crate::pipeline_type::PipelineType::Ingest,
    }
}

#[test]
fn d_host_frame_run_source_roundtrip() {
    let frame = HostFrame::RunSource(SourceStartRequest {
        context: exec_ctx(),
        config: RuntimeSourceConfig(
            crate::runtime_plugins::protocol::RuntimePluginConfigEnvelope {
                plugin_name: "file".into(),
                raw_config_json: "{}".into(),
            },
        ),
        once: true,
        source_ingest_window: Default::default(),
    });
    let bytes = bincode::serialize(&frame).unwrap();
    let decoded: HostFrame = decode_payload(&bytes).unwrap();
    let HostFrame::RunSource(got) = decoded else {
        panic!("expected RunSource");
    };
    assert!(got.once);
    assert_eq!(got.context.pipeline_name, "p");
}

#[test]
fn d_install_schema_delta() {
    let delta = SchemaDelta {
        version: 3,
        namespaces: Default::default(),
    };
    let bytes = bincode::serialize(&HostFrame::InstallSchemaDelta(delta.clone())).unwrap();
    let decoded: HostFrame = decode_payload(&bytes).unwrap();
    let HostFrame::InstallSchemaDelta(got) = decoded else {
        panic!("expected InstallSchemaDelta");
    };
    assert_eq!(got, delta);
}

#[test]
fn d_schema_state_refresh_required() {
    let refresh = RuntimeSchemaRefreshRequest {
        request_id: 9,
        namespace: "ns".into(),
        required_version: 4,
        installed_version: 2,
    };
    let bytes =
        bincode::serialize(&PluginFrame::SchemaStateRefreshRequired(refresh.clone())).unwrap();
    let decoded: PluginFrame = decode_payload(&bytes).unwrap();
    let PluginFrame::SchemaStateRefreshRequired(got) = decoded else {
        panic!("expected SchemaStateRefreshRequired");
    };
    assert_eq!(got, refresh);
    assert_eq!(got.request_id, 9);
}

#[test]
fn d_offset_request_rpc() {
    let req = RuntimeOffsetRpcRequest {
        request_id: 11,
        operation: RuntimeOffsetOperation::Validate {
            key: OffsetKey::new("ns", "p"),
            offset_type: OffsetTypes::Position,
            offset_value: 42,
        },
    };
    let bytes = bincode::serialize(&PluginFrame::OffsetRequest(req.clone())).unwrap();
    let decoded: PluginFrame = decode_payload(&bytes).unwrap();
    let PluginFrame::OffsetRequest(got) = decoded else {
        panic!("expected OffsetRequest");
    };
    assert_eq!(got, req);
}

#[test]
fn d_grouped_compaction_phase() {
    use crate::buffer::compaction_progress::{
        format_in_flight_grouped_compactions, sink_work_in_flight_count, GroupedCompactionTracker,
    };
    use std::time::Duration;
    let tracker = GroupedCompactionTracker::begin(
        "dst-grouped-phase",
        "ns",
        "sink.a",
        2,
        Duration::from_secs(900),
        1,
    );
    let building = format_in_flight_grouped_compactions();
    assert!(building.contains("building_wal_stream"), "{building}");
    tracker.set_phase(GroupedCompactionPhase::UploadingToSink);
    assert!(sink_work_in_flight_count() >= 1);
    let uploading = format_in_flight_grouped_compactions();
    assert!(uploading.contains("uploading_to_sink"), "{uploading}");
    tracker.finish();
}

#[test]
fn e_exact_arrow_eligible() {
    let mut fields = HashMap::new();
    fields.insert(
        "id".into(),
        crate::discover::Metadata::new_with_type(crate::discover::ManifoldDataType::Integer, "id"),
    );
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
    assert!(plan_for_namespace(&fields, false, schema).is_some());
}

#[test]
fn e_exact_arrow_flatten_fallback() {
    let mut fields = HashMap::new();
    fields.insert(
        "id".into(),
        crate::discover::Metadata::new_with_type(crate::discover::ManifoldDataType::Integer, "id"),
    );
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
    assert!(
        plan_for_namespace(&fields, true, schema).is_some(),
        "flatten_events is a source transform; a flat dest schema must still Exact Arrow"
    );
}

#[test]
fn e_exact_arrow_nested_struct_plans() {
    let mut nested = crate::discover::Metadata::new_with_type(
        crate::discover::ManifoldDataType::Record,
        "address",
    );
    nested.fields.insert(
        "city".into(),
        crate::discover::Metadata::new_with_type(crate::discover::ManifoldDataType::String, "city"),
    );
    let mut fields = HashMap::new();
    fields.insert("address".into(), nested);
    let schema = Arc::new(Schema::new(vec![Field::new(
        "address",
        DataType::Struct(vec![Field::new("city", DataType::Utf8, true)].into()),
        true,
    )]));
    assert!(
        plan_for_namespace(&fields, false, schema).is_some(),
        "nested dest Record is Exact Arrow Struct"
    );
}

#[test]
fn e_exact_arrow_plans_from_published_dest() {
    let src = include_str!("../../ingest/exact_arrow.rs");
    let prod = src
        .split("#[cfg(test)]")
        .next()
        .expect("production exact_arrow");
    assert!(
        prod.contains("published_output_metadata"),
        "Exact Arrow cache miss must use the same published dest as ARROW_SCHEMA"
    );
    assert!(prod.contains("fn plan_from_published"));
    assert!(
        !prod.contains("dest_fields_for_exact_plan"),
        "MUST NOT flatten output() a second time into a parallel dest map"
    );
    assert!(
        !prod.contains("fn is_exact_arrow_eligible"),
        "eligibility is plan_from_published, not a second source-tree walker"
    );
    assert!(
        prod.contains("fast_set_value"),
        "array/record dest coerce must use fast-path helpers"
    );
    assert!(
        prod.contains("match_scalar_value_optimized"),
        "decimal dest coerce must use the fast-path scalar match"
    );
    assert!(
        !prod.contains("fn scalar_type_supported"),
        "do not skip dest columns; plan is 1:1 with convert_mfd_to_arrow"
    );
    assert!(
        prod.contains("fn encode_row"),
        "each source row must finish on a scratch builder before it joins the partition"
    );
    assert!(
        prod.contains("concat_batches"),
        "partition finish concatenates encoded row batches, not accumulating ArrayBuilders"
    );
    assert!(
        prod.contains("ENCODED_ROW_CHUNK"),
        "1-row batches concat at a fixed ceiling, not an unbounded Vec"
    );
    assert!(
        !prod.contains("try_append_row(&plan, source, unknown, &mut entry.builders)"),
        "must not append into a shared partition builder; a later TypeMismatch unevens columns"
    );
}

#[test]
fn e_exact_arrow_cdc_batches_use_exact_path() {
    let src = include_str!("../../ingest_work.rs");
    let prod = src
        .split("#[cfg(test)]\nmod cdc_sidecar_tests")
        .next()
        .expect("production ingest_work");
    let start = prod
        .find("let mut used_exact_arrow = false;")
        .expect("exact Arrow gate");
    let arm = prod[start..]
        .split("if used_exact_arrow {")
        .next()
        .expect("exact Arrow arm");
    assert!(
        !arm.contains("!is_cdc_batch"),
        "CDC batches must still take the exact Arrow append path"
    );
    assert!(
        arm.contains("row_cdc_meta"),
        "exact Arrow success must keep the CDC sidecar"
    );
    assert!(
        arm.contains("track_partition_offset_with_key"),
        "exact Arrow success must record partition offsets and CDC meta"
    );
}

#[test]
fn e_exact_arrow_miss_fast_ingest_then_slow() {
    let src = include_str!("../../ingest_work.rs");
    let prod = src
        .split("#[cfg(test)]\nmod cdc_sidecar_tests")
        .next()
        .expect("production ingest_work");
    let start = prod
        .find("if used_exact_arrow {")
        .expect("exact Arrow miss arm");
    let miss = &prod[start..];
    let miss = miss
        .split("if Config::debug_enabled()")
        .next()
        .expect("miss arm end");
    let fast = miss.find("fast_path_ingest").expect("fast ingest coerce");
    let slow = miss
        .find("slow_ingest_blocking")
        .expect("slow ingest evolution");
    assert!(
        fast < slow,
        "Exact Arrow miss must fast-ingest coerce before slow evolution"
    );
    assert!(
        !miss.contains("if let Err(e) = slow_result"),
        "slow ingest Ok JSON is the Exact Arrow retry payload, not discarded"
    );
    assert!(
        !miss.contains("enqueue_legacy_record"),
        "fast ingest is coerce; Exact Arrow remains the only WAL encoder"
    );
}

#[test]
fn e_wal_slice_ref_is_segment_ordinal() {
    let wal_slice = include_str!("../../wal_slice_ref.rs");
    assert!(
        wal_slice.contains("pub ordinal: u64"),
        "Iceberg E identity is (segment_id, ordinal)"
    );
    assert!(
        !wal_slice.contains("pub start: u64"),
        "payload start is catalog layout, not WalSliceRef identity"
    );
    let compact = include_str!("../../buffer/compaction_index.rs");
    let id = compact
        .split("pub(crate) struct CompactionSliceId")
        .nth(1)
        .and_then(|rest| rest.split("impl CompactionSliceId").next())
        .expect("CompactionSliceId");
    assert!(
        id.contains("pub ordinal: u32"),
        "compact slice id is (segment_id, ordinal)"
    );
    assert!(
        !id.contains("source_id") && !id.contains("pub start:") && !id.contains("pub len:"),
        "payload path/start/len are not compact identity"
    );
    let resume = include_str!("../../buffer/ingest_buffer.rs");
    assert!(
        resume.contains("idx.slice_ordinal == wal_ref.ordinal"),
        "manifest resume finds the slice by ordinal after rewrite"
    );
    assert!(
        !resume.contains(
            "idx.start == wal_ref.start && idx.len == wal_ref.len && idx.key == wal_ref.key"
        ),
        "start/len/key change on ALTER rewrite; they are not resume identity"
    );
}

fn wal_handle(
    dir: &std::path::Path,
    pipeline: &str,
) -> (
    std::sync::Arc<crate::buffer::wal_handle::PipelineWalHandle>,
    mfd_wal_catalog::CatalogFence,
) {
    let key = PipelineKey::new("t", "w", pipeline).unwrap();
    let paths = PipelinePaths::disk(dir);
    let fence = mfd_wal_catalog::CatalogFence::local();
    let catalog = memory_catalog_for_test(fence);
    let offsets: Arc<dyn crate::helpers::resume_overlay::ResumeOverlay> =
        crate::helpers::resume_overlay::memory_resume_overlay();
    let handle =
        crate::buffer::wal_handle::PipelineWalHandle::new(key, paths, catalog, offsets, fence);
    (handle, fence)
}

#[test]
fn a_payload_unreadable() {
    use mfd_wal_catalog::{CatalogKey, CatalogRow, CatalogTxn, PutCond};
    let dir = tempfile::tempdir().unwrap();
    let (handle, fence) = wal_handle(dir.path(), "payload-unread");
    std::fs::create_dir_all(handle.paths().segs.as_path()).unwrap();
    let path = handle.paths().segs.join("gone.seg");
    std::fs::write(&path, b"not-segf").unwrap();
    let row = mfd_wal_catalog::SegmentRow {
        segment_id: mfd_identity::SegmentId::new("gone").unwrap(),
        seq: mfd_wal_catalog::CatalogSeq::new(1),
        location: mfd_wal_catalog::PayloadLocation::Disk {
            path: path.to_string_lossy().into_owned(),
        },
        payload_len: 1,
        payload_sha256: [9; 32],
        slice_count: 1,
        done: mfd_wal_catalog::SliceBitmap::new(1),
        offsets: vec![],
        checkpoints: vec![],
        epoch: fence.epoch,
        version: 0,
    };
    let key = CatalogKey::Segment(row.segment_id.clone());
    let mut txn = CatalogTxn::new();
    txn.put(key, CatalogRow::Segment(row), PutCond::NotExists)
        .unwrap();
    handle.catalog().commit(&txn, fence).unwrap();
    assert!(handle.payload_unreadable("gone"));
    assert!(handle.payload_unreadable("missing"));
}

#[test]
fn c_complete_slices_and_reclaim() {
    use mfd_wal_catalog::{CatalogKey, CatalogRow, CatalogTxn, PutCond};
    crate::processor::reset_reclaim_hold();
    let dir = tempfile::tempdir().unwrap();
    let (handle, fence) = wal_handle(dir.path(), "complete-reclaim");
    let id = mfd_identity::SegmentId::new("done-seg").unwrap();
    let row = mfd_wal_catalog::SegmentRow {
        segment_id: id.clone(),
        seq: mfd_wal_catalog::CatalogSeq::new(1),
        location: mfd_wal_catalog::PayloadLocation::Disk {
            path: "/tmp/done-seg.seg".into(),
        },
        payload_len: 1,
        payload_sha256: [3; 32],
        slice_count: 1,
        done: mfd_wal_catalog::SliceBitmap::new(1),
        offsets: vec![],
        checkpoints: vec![],
        epoch: fence.epoch,
        version: 0,
    };
    let mut txn = CatalogTxn::new();
    txn.put(
        CatalogKey::Segment(id.clone()),
        CatalogRow::Segment(row),
        PutCond::NotExists,
    )
    .unwrap();
    handle.catalog().commit(&txn, fence).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let reclaimed = rt
        .block_on(handle.complete_slices_and_reclaim("done-seg", &[0]))
        .unwrap();
    assert!(
        reclaimed,
        "all-done segment below processor cursor reclaims"
    );
    assert!(handle
        .catalog()
        .get(&CatalogKey::Segment(id))
        .unwrap()
        .is_none());
}

fn dest_schema_wal(id: i64, name: &str, amount: i64, seq: u64) -> super::WalEvent {
    super::WalEvent {
        row: super::UserRow {
            id,
            name: name.into(),
            amount,
        },
        mutation: Some(crate::plugins::cdc::MutationKind::Insert),
        order: 1,
        seq,
        ordinal: 0,
        row_i: 0,
    }
}

#[test]
fn d_wal_ingest_succeeds_with_no_dest_table() {
    let world = super::run(&[super::Op::IngestWal(dest_schema_wal(1, "a", 10, 1))]);
    assert!(
        world.snapshots.is_empty(),
        "WAL ingest must not create a dest table"
    );
    assert_eq!(super::catalog_segments(&world).len(), 1);
    assert_eq!(world.payloads.len(), 1);
}

#[test]
fn d_first_compact_creates_lake_second_slice_does_not_drop() {
    let world = super::run(&[
        super::Op::IngestWal(dest_schema_wal(1, "d1", 1, 1)),
        super::Op::CompactThru(1),
        super::Op::IngestWal(dest_schema_wal(2, "d2", 2, 2)),
        super::Op::CompactThru(2),
    ]);
    assert!(
        world.snapshots.len() >= 2,
        "second compact must not drop the first lake snapshot"
    );
    assert_eq!(
        super::current_table(&world),
        [(1, ("d1".to_string(), 1)), (2, ("d2".to_string(), 2)),]
            .into_iter()
            .collect()
    );
}

#[test]
fn d_apply_alter_rename_visible_to_next_compact() {
    use crate::discover::schema_alter::SchemaAlterOp;
    use crate::sqlrt::iceberg_table::snapshot_scan_names;
    use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
    let snapshot = Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::optional(1, "name", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(3, "region", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .unwrap();
    let current = Schema::builder()
        .with_schema_id(1)
        .with_fields(vec![
            NestedField::optional(1, "name", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(3, "region_code", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .unwrap();
    assert_eq!(
        snapshot_scan_names(&current, &snapshot, &["region_code".into(), "name".into()]),
        vec!["region".to_string(), "name".to_string()]
    );
    let world = super::run(&[
        super::Op::IngestWal(dest_schema_wal(1, "a", 10, 1)),
        super::Op::CompactThru(1),
        super::Op::Alter(SchemaAlterOp::Rename {
            from: "name".into(),
            to: "display_name".into(),
        }),
        super::Op::IngestWal(dest_schema_wal(2, "b", 20, 2)),
        super::Op::CompactThru(2),
    ]);
    assert!(world.alter_error.is_none(), "{:?}", world.alter_error);
    assert!(
        world.snapshots.len() >= 2,
        "alter must not drop the lake; next compact still appends"
    );
    assert_eq!(
        super::current_table(&world)
            .get(&1)
            .map(|row| row.0.as_str()),
        Some("a"),
        "rename keeps field id 2; next compact query still sees the lake value"
    );
}
