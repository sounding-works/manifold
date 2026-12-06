use crate::plugins::cdc::{
    MutationKind, OrderToken, WalPartKind, WalPartMeta, WalPartMetaError, WalRowMeta,
};

#[test]
fn cdc_one_model_matrix() {
    mfd_cdc::prove_matrix().unwrap();
}
use crate::sqlrt::cdc_reconcile::{attach_cdc_sidecar, reconcile_cdc};
use crate::sqlrt::dst::{batch_from_row, UserRow};
use arrow::array::{Int32Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use std::sync::Arc;

#[test]
fn b_wal_null_business_key_fail_closed() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![None])),
            Arc::new(StringArray::from(vec!["x"])),
        ],
    )
    .unwrap();
    let wal = attach_cdc_sidecar(
        batch,
        &[MutationKind::Insert],
        &[OrderToken::new(vec![1]).unwrap()],
        1,
        0,
        0,
    )
    .unwrap();
    let err = reconcile_cdc(&[], &[wal], &Default::default(), &["id".into()]).unwrap_err();
    assert!(err.to_string().contains("null business key"), "{err}");
}

#[test]
fn b_unknown_mutation_sidecar_fail_closed() {
    let wal = attach_cdc_sidecar(
        batch_from_row(&UserRow {
            id: 1,
            name: "a".into(),
            amount: 1,
        }),
        &[MutationKind::Insert],
        &[OrderToken::new(vec![1]).unwrap()],
        1,
        0,
        0,
    )
    .unwrap();
    let mut cols = wal.columns().to_vec();
    cols[3] = Arc::new(Int32Array::from(vec![99i32]));
    let wal = RecordBatch::try_new(wal.schema(), cols).unwrap();
    let err = reconcile_cdc(&[], &[wal], &Default::default(), &["id".into()]).unwrap_err();
    assert!(err.to_string().contains("unknown CDC mutation"), "{err}");
}

#[test]
fn b_cdc_rows_on_append_rejected() {
    let meta = WalPartMeta {
        kind: WalPartKind::Append,
        row_count: 1,
        rows: vec![WalRowMeta::new(
            MutationKind::Insert,
            b"e".to_vec(),
            mfd_cdc::OrderToken::new(vec![1]).unwrap(),
        )],
    };
    assert_eq!(
        meta.validate().unwrap_err(),
        WalPartMetaError::CdcRowsOnAppend
    );
}

#[test]
fn b_projection_without_pk_fail_closed() {
    let wal = attach_cdc_sidecar(
        batch_from_row(&UserRow {
            id: 1,
            name: "a".into(),
            amount: 1,
        }),
        &[MutationKind::Insert],
        &[OrderToken::new(vec![1]).unwrap()],
        1,
        0,
        0,
    )
    .unwrap();
    let err = reconcile_cdc(&[], &[wal], &Default::default(), &[]).unwrap_err();
    assert!(
        err.to_string().contains("requires business_key_columns"),
        "{err}"
    );
}

#[test]
fn b_source_transaction_id_range_does_not_split_a_batch() {
    use crate::sqlrt::read_boundary::pin_catalog_range;
    use mfd_cdc::{align_start, append_entry, IngestBatchId, RangeBoundary, SourceTransactionId};
    let mut entries = Vec::new();
    append_entry(
        &mut entries,
        vec![RangeBoundary::Source(SourceTransactionId::from(&b"tx"[..]))],
    );
    append_entry(
        &mut entries,
        vec![RangeBoundary::Source(SourceTransactionId::from(&b"tx"[..]))],
    );
    let (start, tip) = pin_catalog_range(&entries, 2);
    assert_eq!(start, 1);
    assert_eq!(tip, 2);
    assert_eq!(align_start(&entries, 2), 1);
}

#[test]
fn b_idle_ingest_batch_ids_do_not_align() {
    use crate::sqlrt::read_boundary::pin_catalog_range;
    use mfd_cdc::{align_start, append_entry, IngestBatchId, RangeBoundary, SourceTransactionId};
    let mut entries = Vec::new();
    append_entry(
        &mut entries,
        vec![RangeBoundary::Ingest(IngestBatchId::new(1).unwrap())],
    );
    append_entry(
        &mut entries,
        vec![RangeBoundary::Ingest(IngestBatchId::new(2).unwrap())],
    );
    let (start, tip) = pin_catalog_range(&entries, 2);
    assert_eq!(start, 2);
    assert_eq!(tip, 2);
    assert_eq!(align_start(&entries, 2), 2);
    assert_eq!(
        mfd_cdc::range_boundary(None, IngestBatchId::new(1).unwrap()),
        RangeBoundary::Ingest(IngestBatchId::new(1).unwrap())
    );
    assert_eq!(
        mfd_cdc::range_boundary(
            Some(&SourceTransactionId::from(&b"tx"[..])),
            IngestBatchId::new(1).unwrap()
        ),
        RangeBoundary::Source(SourceTransactionId::from(&b"tx"[..]))
    );
}

#[test]
fn j_debezium_op_maps_to_mutation_kind() {
    assert_eq!(
        MutationKind::try_from_debezium_op("c").unwrap(),
        MutationKind::Insert
    );
    assert_eq!(
        MutationKind::try_from_debezium_op("u").unwrap(),
        MutationKind::Update
    );
    assert_eq!(
        MutationKind::try_from_debezium_op("d").unwrap(),
        MutationKind::Delete
    );
    assert_eq!(
        MutationKind::try_from_debezium_op("r").unwrap(),
        MutationKind::Snapshot
    );
    assert!(MutationKind::try_from_debezium_op("x").is_err());
    assert_eq!(MutationKind::Insert.as_debezium_op(), "c");
    assert_eq!(MutationKind::Update.as_debezium_op(), "u");
    assert_eq!(MutationKind::Delete.as_debezium_op(), "d");
    assert_eq!(MutationKind::Snapshot.as_debezium_op(), "r");
}
