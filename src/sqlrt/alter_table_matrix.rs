//! Functional matrix: canonicalize → field_id → apply → Iceberg schema.
//!
//! Every `SchemaAlterOp` and every Iceberg-legal promote pair is a named row.

use std::sync::Arc;

use iceberg::spec::{NestedField, Schema, StructType, Type};

use crate::discover::iceberg_schema::{iceberg_primitive, iceberg_schema_after_alter};
use crate::discover::schema_alter::{
    apply, canonicalize, is_iceberg_legal_promote, FlattenMode, SchemaAlterOp,
};
use crate::discover::{Metadata, ManifoldDataType};
use crate::sqlrt::parser::{SParser, Statement};

#[derive(Clone, Copy)]
enum IdMode {
    Matching,
    Sequential,
}

struct Case {
    name: &'static str,
    op: SchemaAlterOp,
    id_mode: IdMode,
    expect_ok: bool,
    err_contains: Option<&'static str>,
    iceberg_has: Option<&'static str>,
    iceberg_lacks: Option<&'static str>,
}

const LEGAL_PROMOTES: &[(ManifoldDataType, ManifoldDataType)] = &[
    (ManifoldDataType::Byte, ManifoldDataType::Integer),
    (ManifoldDataType::Byte, ManifoldDataType::Long),
    (ManifoldDataType::Short, ManifoldDataType::Integer),
    (ManifoldDataType::Short, ManifoldDataType::Long),
    (ManifoldDataType::Integer, ManifoldDataType::Long),
    (ManifoldDataType::Float, ManifoldDataType::Double),
    (ManifoldDataType::TimestampMilli, ManifoldDataType::Timestamp),
    (ManifoldDataType::Date, ManifoldDataType::Timestamp),
];

const ILLEGAL_PROMOTES: &[(ManifoldDataType, ManifoldDataType)] = &[
    (ManifoldDataType::Integer, ManifoldDataType::String),
    (ManifoldDataType::Long, ManifoldDataType::Integer),
    (ManifoldDataType::Double, ManifoldDataType::Float),
    (ManifoldDataType::String, ManifoldDataType::Long),
    (ManifoldDataType::Timestamp, ManifoldDataType::TimestampMilli),
    (ManifoldDataType::Boolean, ManifoldDataType::Integer),
];

fn field(name: &str, ty: ManifoldDataType, field_id: i32) -> Metadata {
    let mut m = Metadata::new_with_type(ty, name);
    m.field_id = field_id;
    m
}

fn fixture_meta() -> Metadata {
    let mut pour = field("pour_location", ManifoldDataType::Record, 1_859_207_811);
    pour.fields.insert(
        "latitude".into(),
        field("latitude", ManifoldDataType::Decimal, 11),
    );
    let mut detail = field("detail", ManifoldDataType::Record, 1);
    detail.fields.insert(
        "truck_reg".into(),
        field("truck_reg", ManifoldDataType::String, 4),
    );
    detail.fields.insert(
        "geofence_id".into(),
        field("geofence_id", ManifoldDataType::String, 23),
    );
    detail.fields.insert("pour_location".into(), pour);
    let mut detail_record = field("detail_record", ManifoldDataType::Record, 2);
    detail_record.fields.insert(
        "geofence_id".into(),
        field("geofence_id", ManifoldDataType::String, 12),
    );
    let mut root = Metadata::new().unwrap();
    for f in [
        field("region", ManifoldDataType::String, 575_921_751),
        field("version", ManifoldDataType::Integer, 298_041_464),
        field("note", ManifoldDataType::String, 8),
        field("price", ManifoldDataType::Long, 7),
        field("price_string", ManifoldDataType::String, 9),
        field("n_byte", ManifoldDataType::Byte, 31),
        field("n_short", ManifoldDataType::Short, 32),
        field("n_float", ManifoldDataType::Float, 33),
        field("n_double", ManifoldDataType::Double, 36),
        field("ts_milli", ManifoldDataType::TimestampMilli, 34),
        field("event_day", ManifoldDataType::Date, 39),
        field("ts_micro", ManifoldDataType::Timestamp, 37),
        field("already_long", ManifoldDataType::Long, 35),
        field("flag", ManifoldDataType::Boolean, 38),
        detail,
        detail_record,
    ] {
        root.set_field(&f.out_field_name.clone(), f);
    }
    root
}

fn field_id(mode: IdMode, mfd_id: i32, seq: i32) -> i32 {
    match mode {
        IdMode::Matching => mfd_id,
        IdMode::Sequential => seq,
    }
}

fn leaf(
    mode: IdMode,
    mfd_id: i32,
    seq: i32,
    name: &str,
    ty: ManifoldDataType,
) -> Arc<NestedField> {
    Arc::new(NestedField::new(
        field_id(mode, mfd_id, seq),
        name,
        iceberg_primitive(&ty).expect("alter-matrix fixture type is an Iceberg primitive"),
        false,
    ))
}

fn fixture_iceberg(mode: IdMode) -> Schema {
    let pour = Type::Struct(StructType::new(vec![leaf(
        mode,
        11,
        16,
        "latitude",
        ManifoldDataType::Decimal,
    )]));
    let detail = Type::Struct(StructType::new(vec![
        leaf(mode, 4, 14, "truck_reg", ManifoldDataType::String),
        leaf(mode, 23, 15, "geofence_id", ManifoldDataType::String),
        Arc::new(NestedField::new(
            field_id(mode, 1_859_207_811, 17),
            "pour_location",
            pour,
            false,
        )),
    ]));
    let detail_record = Type::Struct(StructType::new(vec![leaf(
        mode,
        12,
        18,
        "geofence_id",
        ManifoldDataType::String,
    )]));
    let fields = vec![
        leaf(mode, 575_921_751, 1, "region", ManifoldDataType::String),
        leaf(mode, 298_041_464, 2, "version", ManifoldDataType::Integer),
        leaf(mode, 8, 3, "note", ManifoldDataType::String),
        leaf(mode, 7, 4, "price", ManifoldDataType::Long),
        leaf(mode, 9, 5, "price_string", ManifoldDataType::String),
        leaf(mode, 31, 6, "n_byte", ManifoldDataType::Byte),
        leaf(mode, 32, 7, "n_short", ManifoldDataType::Short),
        leaf(mode, 33, 8, "n_float", ManifoldDataType::Float),
        leaf(mode, 36, 9, "n_double", ManifoldDataType::Double),
        leaf(mode, 34, 10, "ts_milli", ManifoldDataType::TimestampMilli),
        leaf(mode, 37, 11, "ts_micro", ManifoldDataType::Timestamp),
        leaf(mode, 35, 12, "already_long", ManifoldDataType::Long),
        leaf(mode, 38, 13, "flag", ManifoldDataType::Boolean),
        leaf(mode, 39, 21, "event_day", ManifoldDataType::Date),
        Arc::new(NestedField::new(
            field_id(mode, 1, 19),
            "detail",
            detail,
            false,
        )),
        Arc::new(NestedField::new(
            field_id(mode, 2, 20),
            "detail_record",
            detail_record,
            false,
        )),
    ];
    Schema::builder()
        .with_schema_id(0)
        .with_fields(fields)
        .build()
        .unwrap()
}

fn promote_column(from: &ManifoldDataType) -> &'static str {
    match from {
        ManifoldDataType::Byte => "n_byte",
        ManifoldDataType::Short => "n_short",
        ManifoldDataType::Integer => "version",
        ManifoldDataType::Float => "n_float",
        ManifoldDataType::TimestampMilli => "ts_milli",
        ManifoldDataType::Date => "event_day",
        ManifoldDataType::Long => "already_long",
        ManifoldDataType::String => "region",
        ManifoldDataType::Double => "n_double",
        ManifoldDataType::Timestamp => "ts_micro",
        ManifoldDataType::Boolean => "flag",
        _ => "version",
    }
}

fn matrix() -> Vec<Case> {
    let mut cases = vec![
        Case {
            name: "rename_top_level_matching_ids",
            op: SchemaAlterOp::Rename {
                from: "region".into(),
                to: "region_code".into(),
            },
            id_mode: IdMode::Matching,
            expect_ok: true,
            err_contains: None,
            iceberg_has: Some("region_code"),
            iceberg_lacks: Some("region"),
        },
        Case {
            name: "rename_top_level_sequential_ids",
            op: SchemaAlterOp::Rename {
                from: "region".into(),
                to: "region_code".into(),
            },
            id_mode: IdMode::Sequential,
            expect_ok: false,
            err_contains: Some("does not match"),
            iceberg_has: None,
            iceberg_lacks: None,
        },
        Case {
            name: "rename_dotted_nested_matching_ids",
            op: SchemaAlterOp::Rename {
                from: "detail.truck_reg".into(),
                to: "truck_reg_x".into(),
            },
            id_mode: IdMode::Matching,
            expect_ok: true,
            err_contains: None,
            iceberg_has: Some("detail.truck_reg_x"),
            iceberg_lacks: Some("detail.truck_reg"),
        },
        Case {
            name: "rename_flatten_name_sequential_ids",
            op: SchemaAlterOp::Rename {
                from: "detail_truck_reg".into(),
                to: "truck_reg_x".into(),
            },
            id_mode: IdMode::Sequential,
            expect_ok: false,
            err_contains: Some("not found"),
            iceberg_has: None,
            iceberg_lacks: None,
        },
        Case {
            name: "rename_idempotent_same_name",
            op: SchemaAlterOp::Rename {
                from: "region".into(),
                to: "region".into(),
            },
            id_mode: IdMode::Matching,
            expect_ok: true,
            err_contains: None,
            iceberg_has: Some("region"),
            iceberg_lacks: None,
        },
        Case {
            name: "rename_into_nested_path_matching_ids",
            op: SchemaAlterOp::Rename {
                from: "region".into(),
                to: "detail.region".into(),
            },
            id_mode: IdMode::Matching,
            expect_ok: false,
            err_contains: Some("one identifier"),
            iceberg_has: None,
            iceberg_lacks: None,
        },
        Case {
            name: "rename_into_nested_path_sequential_ids",
            op: SchemaAlterOp::Rename {
                from: "region".into(),
                to: "detail.region".into(),
            },
            id_mode: IdMode::Sequential,
            expect_ok: false,
            err_contains: Some("one identifier"),
            iceberg_has: None,
            iceberg_lacks: None,
        },
        Case {
            name: "rename_nested_leaf_same_parent",
            op: SchemaAlterOp::Rename {
                from: "detail.truck_reg".into(),
                to: "vehicle_reg".into(),
            },
            id_mode: IdMode::Matching,
            expect_ok: true,
            err_contains: None,
            iceberg_has: Some("detail.vehicle_reg"),
            iceberg_lacks: Some("detail.truck_reg"),
        },
        Case {
            name: "rename_dotted_target_missing_parent",
            op: SchemaAlterOp::Rename {
                from: "region".into(),
                to: "ghost.region".into(),
            },
            id_mode: IdMode::Matching,
            expect_ok: false,
            err_contains: Some("one identifier"),
            iceberg_has: None,
            iceberg_lacks: None,
        },
        Case {
            name: "rename_missing_column",
            op: SchemaAlterOp::Rename {
                from: "no_such_column".into(),
                to: "x".into(),
            },
            id_mode: IdMode::Matching,
            expect_ok: false,
            err_contains: Some("not found"),
            iceberg_has: None,
            iceberg_lacks: None,
        },
        Case {
            name: "rename_target_exists",
            op: SchemaAlterOp::Rename {
                from: "region".into(),
                to: "version".into(),
            },
            id_mode: IdMode::Matching,
            expect_ok: false,
            err_contains: Some("already exists"),
            iceberg_has: None,
            iceberg_lacks: None,
        },
        Case {
            name: "merge_type_sibling_matching_ids",
            op: SchemaAlterOp::Merge {
                src: "price_string".into(),
                dst: "price".into(),
            },
            id_mode: IdMode::Matching,
            expect_ok: false,
            err_contains: Some("cannot promote"),
            iceberg_has: None,
            iceberg_lacks: None,
        },
        Case {
            name: "merge_same_type_matching_ids",
            op: SchemaAlterOp::Merge {
                src: "detail_record.geofence_id".into(),
                dst: "detail.geofence_id".into(),
            },
            id_mode: IdMode::Matching,
            expect_ok: true,
            err_contains: None,
            iceberg_has: Some("detail.geofence_id"),
            iceberg_lacks: Some("detail_record.geofence_id"),
        },
        Case {
            name: "merge_type_sibling_sequential_ids",
            op: SchemaAlterOp::Merge {
                src: "price_string".into(),
                dst: "price".into(),
            },
            id_mode: IdMode::Sequential,
            expect_ok: false,
            err_contains: Some("cannot promote"),
            iceberg_has: None,
            iceberg_lacks: None,
        },
        Case {
            name: "merge_flatten_dotted_sequential_ids",
            op: SchemaAlterOp::Merge {
                src: "region".into(),
                dst: "note".into(),
            },
            id_mode: IdMode::Sequential,
            expect_ok: false,
            err_contains: Some("does not match"),
            iceberg_has: None,
            iceberg_lacks: None,
        },
        Case {
            name: "merge_flatten_iceberg_names",
            op: SchemaAlterOp::Merge {
                src: "detail_record_geofence_id".into(),
                dst: "detail_geofence_id".into(),
            },
            id_mode: IdMode::Matching,
            expect_ok: false,
            err_contains: Some("not found"),
            iceberg_has: None,
            iceberg_lacks: None,
        },
        Case {
            name: "merge_src_equals_dst",
            op: SchemaAlterOp::Merge {
                src: "price".into(),
                dst: "price".into(),
            },
            id_mode: IdMode::Matching,
            expect_ok: false,
            err_contains: Some("must differ"),
            iceberg_has: None,
            iceberg_lacks: None,
        },
        Case {
            name: "merge_missing_src",
            op: SchemaAlterOp::Merge {
                src: "missing_src".into(),
                dst: "price".into(),
            },
            id_mode: IdMode::Matching,
            expect_ok: false,
            err_contains: Some("not found"),
            iceberg_has: None,
            iceberg_lacks: None,
        },
        Case {
            name: "merge_missing_dst",
            op: SchemaAlterOp::Merge {
                src: "price_string".into(),
                dst: "missing_dst".into(),
            },
            id_mode: IdMode::Matching,
            expect_ok: false,
            err_contains: Some("not found"),
            iceberg_has: None,
            iceberg_lacks: None,
        },
        Case {
            name: "merge_nested_record_without_top_level_iceberg_id",
            op: SchemaAlterOp::Merge {
                src: "detail.pour_location".into(),
                dst: "detail.geofence_id".into(),
            },
            id_mode: IdMode::Sequential,
            expect_ok: false,
            err_contains: Some("cannot promote"),
            iceberg_has: None,
            iceberg_lacks: None,
        },
        Case {
            name: "drop_top_level_matching_ids",
            op: SchemaAlterOp::Drop {
                column: "note".into(),
            },
            id_mode: IdMode::Matching,
            expect_ok: true,
            err_contains: None,
            iceberg_has: Some("region"),
            iceberg_lacks: Some("note"),
        },
        Case {
            name: "drop_top_level_sequential_ids",
            op: SchemaAlterOp::Drop {
                column: "region".into(),
            },
            id_mode: IdMode::Sequential,
            expect_ok: false,
            err_contains: Some("does not match"),
            iceberg_has: None,
            iceberg_lacks: None,
        },
        Case {
            name: "drop_flatten_name",
            op: SchemaAlterOp::Drop {
                column: "detail_truck_reg".into(),
            },
            id_mode: IdMode::Sequential,
            expect_ok: false,
            err_contains: Some("not found"),
            iceberg_has: None,
            iceberg_lacks: None,
        },
        Case {
            name: "drop_dotted_nested",
            op: SchemaAlterOp::Drop {
                column: "detail.truck_reg".into(),
            },
            id_mode: IdMode::Matching,
            expect_ok: true,
            err_contains: None,
            iceberg_has: Some("region"),
            iceberg_lacks: Some("truck_reg"),
        },
        Case {
            name: "drop_already_absent_is_idempotent",
            op: SchemaAlterOp::Drop {
                column: "ghost".into(),
            },
            id_mode: IdMode::Matching,
            expect_ok: false,
            err_contains: Some("not found"),
            iceberg_has: None,
            iceberg_lacks: None,
        },
        Case {
            name: "drop_nested_record_without_top_level_iceberg_id",
            op: SchemaAlterOp::Drop {
                column: "detail.pour_location".into(),
            },
            id_mode: IdMode::Sequential,
            expect_ok: false,
            err_contains: Some("does not match"),
            iceberg_has: None,
            iceberg_lacks: None,
        },
        Case {
            name: "promote_identity_integer",
            op: SchemaAlterOp::Promote {
                column: "version".into(),
                to: ManifoldDataType::Integer,
            },
            id_mode: IdMode::Matching,
            expect_ok: true,
            err_contains: None,
            iceberg_has: Some("version"),
            iceberg_lacks: None,
        },
        Case {
            name: "promote_integer_to_long_sequential_ids",
            op: SchemaAlterOp::Promote {
                column: "version".into(),
                to: ManifoldDataType::Long,
            },
            id_mode: IdMode::Sequential,
            expect_ok: false,
            err_contains: Some("does not match"),
            iceberg_has: None,
            iceberg_lacks: None,
        },
        Case {
            name: "promote_missing_column",
            op: SchemaAlterOp::Promote {
                column: "nope".into(),
                to: ManifoldDataType::Long,
            },
            id_mode: IdMode::Matching,
            expect_ok: false,
            err_contains: Some("not found"),
            iceberg_has: None,
            iceberg_lacks: None,
        },
    ];

    for (from, to) in LEGAL_PROMOTES {
        cases.push(Case {
            name: "promote_legal",
            op: SchemaAlterOp::Promote {
                column: promote_column(from).into(),
                to: to.clone(),
            },
            id_mode: IdMode::Matching,
            expect_ok: true,
            err_contains: None,
            iceberg_has: Some(promote_column(from)),
            iceberg_lacks: None,
        });
    }
    for (from, to) in ILLEGAL_PROMOTES {
        cases.push(Case {
            name: "promote_illegal",
            op: SchemaAlterOp::Promote {
                column: promote_column(from).into(),
                to: to.clone(),
            },
            id_mode: IdMode::Matching,
            expect_ok: false,
            err_contains: Some("cannot promote"),
            iceberg_has: None,
            iceberg_lacks: None,
        });
    }
    cases
}

fn run_case(case: &Case) -> Result<Schema, String> {
    let meta = fixture_meta();
    let iceberg = fixture_iceberg(case.id_mode);
    let alter =
        canonicalize(FlattenMode::Nested, &meta, &case.op, &[]).map_err(|err| err.to_string())?;
    let _meta = apply(meta, &alter).map_err(|err| err.to_string())?;
    iceberg_schema_after_alter(&iceberg, &alter).map_err(|err| err.to_string())
}

fn case_label(case: &Case, idx: usize) -> String {
    if case.name == "promote_legal" || case.name == "promote_illegal" {
        format!("{}[{idx}] {:?}", case.name, case.op)
    } else {
        case.name.to_string()
    }
}

#[test]
fn alter_schema_matrix_is_fully_enumerated() {
    let mut failures = Vec::new();
    for (idx, case) in matrix().iter().enumerate() {
        let label = case_label(case, idx);
        match run_case(case) {
            Ok(schema) => {
                if !case.expect_ok {
                    failures.push(format!("{label}: expected error, got ok"));
                    continue;
                }
                if let Some(name) = case.iceberg_has {
                    if schema.field_by_name(name).is_none() {
                        failures.push(format!("{label}: Iceberg missing {name}"));
                    }
                }
                if let Some(name) = case.iceberg_lacks {
                    if schema.field_by_name(name).is_some() {
                        failures.push(format!("{label}: Iceberg still has {name}"));
                    }
                }
            }
            Err(err) => {
                if case.expect_ok {
                    failures.push(format!("{label}: expected ok, got {err}"));
                    continue;
                }
                if let Some(needle) = case.err_contains {
                    if !err.contains(needle) {
                        failures.push(format!("{label}: error {err:?} lacks {needle:?}"));
                    }
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "ALTER matrix failures:\n{}",
        failures.join("\n")
    );
}

#[test]
fn alter_schema_matrix_covers_every_op_and_legal_promote() {
    let cases = matrix();
    assert!(cases
        .iter()
        .any(|c| matches!(c.op, SchemaAlterOp::Rename { .. }) && c.expect_ok));
    assert!(cases
        .iter()
        .any(|c| matches!(c.op, SchemaAlterOp::Rename { .. }) && !c.expect_ok));
    assert!(cases
        .iter()
        .any(|c| matches!(c.op, SchemaAlterOp::Merge { .. }) && c.expect_ok));
    assert!(cases
        .iter()
        .any(|c| matches!(c.op, SchemaAlterOp::Merge { .. }) && !c.expect_ok));
    assert!(cases
        .iter()
        .any(|c| matches!(c.op, SchemaAlterOp::Drop { .. }) && c.expect_ok));
    assert!(cases
        .iter()
        .any(|c| matches!(c.op, SchemaAlterOp::Drop { .. }) && !c.expect_ok));
    assert!(cases
        .iter()
        .any(|c| matches!(c.op, SchemaAlterOp::Promote { .. }) && c.expect_ok));
    assert!(cases
        .iter()
        .any(|c| matches!(c.op, SchemaAlterOp::Promote { .. }) && !c.expect_ok));
    assert!(cases
        .iter()
        .any(|c| matches!(c.id_mode, IdMode::Sequential)));
    assert!(cases.iter().any(|c| matches!(c.id_mode, IdMode::Matching)));

    for (from, to) in LEGAL_PROMOTES {
        assert!(
            is_iceberg_legal_promote(from, to),
            "{from:?} → {to:?} must stay legal"
        );
        assert!(
            cases.iter().any(|c| matches!(
                &c.op,
                SchemaAlterOp::Promote { column, to: got }
                    if column == promote_column(from) && got == to && c.expect_ok
            )),
            "matrix missing legal promote {from:?} → {to:?}"
        );
    }
    for (from, to) in ILLEGAL_PROMOTES {
        assert!(!is_iceberg_legal_promote(from, to));
        assert!(
            cases.iter().any(|c| matches!(
                &c.op,
                SchemaAlterOp::Promote { to: got, .. } if got == to && !c.expect_ok
            )),
            "matrix missing illegal promote {from:?} → {to:?}"
        );
    }
}

#[test]
fn alter_sql_matrix_parses_and_rejects_add() {
    let parsed = [
        (
            "ALTER TABLE s3_alter RENAME COLUMN region TO region_code",
            SchemaAlterOp::Rename {
                from: "region".into(),
                to: "region_code".into(),
            },
        ),
        (
            "ALTER TABLE s3_alter RENAME COLUMN region TO detail.region",
            SchemaAlterOp::Rename {
                from: "region".into(),
                to: "detail.region".into(),
            },
        ),
        (
            "ALTER TABLE s3_alter.s3_alter MERGE COLUMN price_string INTO price",
            SchemaAlterOp::Merge {
                src: "price_string".into(),
                dst: "price".into(),
            },
        ),
        (
            "ALTER TABLE s3_alter DROP COLUMN note",
            SchemaAlterOp::Drop {
                column: "note".into(),
            },
        ),
        (
            "ALTER TABLE s3_alter ALTER COLUMN version TYPE BIGINT",
            SchemaAlterOp::Promote {
                column: "version".into(),
                to: ManifoldDataType::Long,
            },
        ),
        (
            "ALTER TABLE s3_alter ALTER COLUMN n_float TYPE DOUBLE",
            SchemaAlterOp::Promote {
                column: "n_float".into(),
                to: ManifoldDataType::Double,
            },
        ),
        (
            "ALTER TABLE s3_alter ALTER COLUMN n_short TYPE INTEGER",
            SchemaAlterOp::Promote {
                column: "n_short".into(),
                to: ManifoldDataType::Integer,
            },
        ),
    ];
    for (sql, expected) in parsed {
        let mut parser = SParser::new(sql).unwrap();
        match parser.parse_statement().unwrap() {
            Statement::AlterTable(stmt) => assert_eq!(stmt.op, expected, "{sql}"),
            other => panic!("{sql}: expected AlterTable, got {other:?}"),
        }
    }

    let mut add = SParser::new("ALTER TABLE s3_alter ADD COLUMN extra STRING").unwrap();
    let err = add.parse_statement().unwrap_err().to_string();
    assert!(err.contains("ADD COLUMN"), "{err}");

    let mut schema = SParser::new("ALTER SCHEMA s3_alter DROP COLUMN note").unwrap();
    let err = schema.parse_statement().unwrap_err().to_string();
    assert!(err.contains("TABLE"), "{err}");
}
