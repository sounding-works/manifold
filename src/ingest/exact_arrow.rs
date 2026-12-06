//! Direct Arrow builder path for flat, metadata-stable namespaces.
//!
//! One SoT: published dest (`published_output_metadata` → `convert_mfd_to_arrow`).
//! Exact Arrow WAL schema is that Arrow schema. Compact projects onto it.
//! `PipelineMetadata::output` is the alter fold that published dest already uses;
//! JSON flatten reads that nested tree. Do not flatten `output()` a second time.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanBuilder, Float32Builder, Float64Builder, Int16Builder, Int32Builder,
    Int64Builder, Int8Builder, RecordBatch, StringBuilder, TimestampMillisecondBuilder,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow::error::ArrowError;
use serde_json::Value;

use crate::discover::{
    DateParserKind, ManifoldDataType, Metadata, OutputMetadata, PipelineMetadata,
};
use crate::helpers::configuration::Config;
use crate::helpers::Helpers;
use crate::ingest::fast_ingest::{fast_set_date, validate_required_fields};
use crate::metrics::ingest_profile;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExactArrowFallbackReason {
    IneligibleSchema,
    NotObject,
    MissingRequired,
    TypeMismatch,
    DateParseFailed,
    BuilderError,
}

impl std::fmt::Display for ExactArrowFallbackReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::IneligibleSchema => write!(f, "ineligible schema"),
            Self::NotObject => write!(f, "source is not an object"),
            Self::MissingRequired => write!(f, "missing required field"),
            Self::TypeMismatch => write!(f, "type mismatch"),
            Self::DateParseFailed => write!(f, "date parse failed"),
            Self::BuilderError => write!(f, "arrow builder error"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ExactColumnSpec {
    pub source_field: String,
    pub out_field_name: String,
    pub data_type: ManifoldDataType,
    pub nullable: bool,
    pub default_value: Option<Value>,
    pub date_candidate: Option<crate::discover::DateCandidate>,
    pub date_parser_kind: Option<DateParserKind>,
    pub timezone: bool,
    /// Pre-built map for `fast_set_date` (date columns only).
    pub date_parse_map: Option<Arc<HashMap<String, Metadata>>>,
}

#[derive(Debug, Clone)]
pub struct ExactArrowPlan {
    pub schema: SchemaRef,
    pub columns: Vec<ExactColumnSpec>,
    /// JSON keys Exact Arrow reads (out names after flatten, else source names).
    pub allowed_source_fields: HashSet<String>,
}

/// Unknown JSON keys on append: miss so evolution can add a field; ignore after
/// the dest fold is current (DROP leftovers are not columns).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnknownJsonKeys {
    Miss,
    Ignore,
}

fn scalar_type_supported(dt: &ManifoldDataType) -> bool {
    matches!(
        dt,
        ManifoldDataType::String
            | ManifoldDataType::Long
            | ManifoldDataType::Integer
            | ManifoldDataType::Short
            | ManifoldDataType::Byte
            | ManifoldDataType::Double
            | ManifoldDataType::Float
            | ManifoldDataType::Boolean
            | ManifoldDataType::Timestamp
            | ManifoldDataType::TimestampMilli
            | ManifoldDataType::Date
    )
}

fn published_out_name(meta: &OutputMetadata) -> &str {
    if meta.out_field_name.is_empty() {
        meta.source_field_name.as_str()
    } else {
        meta.out_field_name.as_str()
    }
}

fn json_field_name(meta: &OutputMetadata, flatten: bool, out_name: &str) -> String {
    if flatten {
        out_name.to_string()
    } else if meta.source_field_name.is_empty() {
        String::new()
    } else {
        meta.source_field_name.clone()
    }
}

fn source_meta_for_dest<'a>(
    fields: &'a HashMap<String, Metadata>,
    field_id: i32,
    out_name: &str,
) -> Option<&'a Metadata> {
    for meta in fields.values() {
        if field_id != 0 && meta.field_id == field_id {
            return Some(meta);
        }
        let name = if meta.out_field_name.is_empty() {
            meta.source_field_name.as_str()
        } else {
            meta.out_field_name.as_str()
        };
        if name == out_name || meta.source_field_name == out_name {
            return Some(meta);
        }
        if let Some(found) = source_meta_for_dest(meta.fields.as_ref(), field_id, out_name) {
            return Some(found);
        }
    }
    None
}

fn date_parse_map(
    source_fields: Option<&HashMap<String, Metadata>>,
    field_id: i32,
    out_name: &str,
    json_key: &str,
    data_type: &ManifoldDataType,
) -> Option<Arc<HashMap<String, Metadata>>> {
    if !matches!(data_type, ManifoldDataType::Date) {
        return None;
    }
    let meta = source_fields.and_then(|fields| source_meta_for_dest(fields, field_id, out_name))?;
    let mut field_map = HashMap::new();
    field_map.insert(json_key.to_string(), meta.clone());
    Some(Arc::new(field_map))
}

/// Plan columns 1:1 with the published Arrow schema (WAL schema = dest schema).
pub fn plan_from_published(
    published: &OutputMetadata,
    flatten: bool,
    schema: SchemaRef,
    source_fields: Option<&HashMap<String, Metadata>>,
) -> Option<ExactArrowPlan> {
    let mut by_out: HashMap<&str, &OutputMetadata> = HashMap::new();
    for (key, meta) in published.fields.iter() {
        let name = published_out_name(meta);
        let name = if name.is_empty() { key.as_str() } else { name };
        by_out.insert(name, meta);
    }

    let mut columns = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let out_name = field.name().as_str();
        if out_name == crate::converters::mfd_arrow::EMPTY_STRUCT_MARKER_FIELD {
            continue;
        }
        let Some(meta) = by_out.get(out_name) else {
            return None;
        };
        if !meta.fields.is_empty() {
            return None;
        }
        if !scalar_type_supported(&meta.determined_type) {
            return None;
        }
        let json_key = json_field_name(meta, flatten, out_name);
        columns.push(ExactColumnSpec {
            source_field: json_key.clone(),
            out_field_name: out_name.to_string(),
            data_type: meta.determined_type.clone(),
            nullable: meta.nullable(),
            default_value: meta.default_value().cloned(),
            date_candidate: None,
            date_parser_kind: None,
            timezone: false,
            date_parse_map: date_parse_map(
                source_fields,
                meta.field_id(),
                out_name,
                &json_key,
                &meta.determined_type,
            ),
        });
    }

    if columns.is_empty() {
        return None;
    }

    let allowed_source_fields = columns
        .iter()
        .map(|col| col.source_field.clone())
        .filter(|name| !name.is_empty())
        .collect();

    Some(ExactArrowPlan {
        schema,
        columns,
        allowed_source_fields,
    })
}

pub fn plan_for_namespace(
    fields: &HashMap<String, Metadata>,
    flatten: bool,
    schema: SchemaRef,
) -> Option<ExactArrowPlan> {
    let mut ns = Metadata::new().ok()?;
    ns.fields = Box::new(fields.clone());
    plan_from_published(
        &OutputMetadata::from_metadata(&ns),
        flatten,
        schema,
        Some(fields),
    )
}

/// Flatten nested source JSON onto metadata `out_field_name`. Fail closed.
pub fn prepare_exact_arrow_source<'a>(
    source: &'a Value,
    fields: &HashMap<String, Metadata>,
    flatten: bool,
) -> Result<Cow<'a, Value>, ExactArrowFallbackReason> {
    if !flatten {
        return Ok(Cow::Borrowed(source));
    }
    crate::helpers::Helpers::flatten(source, fields)
        .map(Cow::Owned)
        .map_err(|_| ExactArrowFallbackReason::TypeMismatch)
}

/// Per-batch cache keyed by `(namespace, schema_version)`. Schema version is the
/// monotonic `ARROW_SCHEMA_VERSION` string so evolution mid-batch routes rows to
/// a new partition without reusing a stale plan.
///
/// Cache miss uses the same published dest as `ARROW_SCHEMA` / compact.
pub fn resolve_cached_exact_plan(
    cache: &mut HashMap<(String, String), Arc<ExactArrowPlan>>,
    namespace: &str,
    schema_version: &str,
    config: &Config,
    pipeline: &PipelineMetadata,
    flatten: bool,
    schema: SchemaRef,
) -> Option<Arc<ExactArrowPlan>> {
    let key = (namespace.to_string(), schema_version.to_string());
    if let Some(plan) = cache.get(&key) {
        return Some(Arc::clone(plan));
    }
    let published = crate::runtime_plugins::schema_state::published_output_metadata(
        config, pipeline, namespace,
    )
    .ok()
    .flatten()?;
    let source = pipeline.output(namespace).ok()?;
    let started = std::time::Instant::now();
    let plan = plan_from_published(&published, flatten, schema, Some(source.fields.as_ref()))?;
    ingest_profile::add_exact_plan_ns(started.elapsed().as_nanos() as u64);
    let plan = Arc::new(plan);
    cache.insert(key, Arc::clone(&plan));
    Some(plan)
}

enum ColumnBuilder {
    String(StringBuilder),
    Int8(Int8Builder),
    Int16(Int16Builder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    Boolean(BooleanBuilder),
    Timestamp(TimestampMillisecondBuilder),
}

impl ColumnBuilder {
    fn with_capacity(capacity: usize, data_type: &DataType) -> Result<Self, ArrowError> {
        Ok(match data_type {
            DataType::Utf8 => Self::String(StringBuilder::with_capacity(capacity, capacity * 16)),
            DataType::Int8 => Self::Int8(Int8Builder::with_capacity(capacity)),
            DataType::Int16 => Self::Int16(Int16Builder::with_capacity(capacity)),
            DataType::Int32 => Self::Int32(Int32Builder::with_capacity(capacity)),
            DataType::Int64 => Self::Int64(Int64Builder::with_capacity(capacity)),
            DataType::Float32 => Self::Float32(Float32Builder::with_capacity(capacity)),
            DataType::Float64 => Self::Float64(Float64Builder::with_capacity(capacity)),
            DataType::Boolean => Self::Boolean(BooleanBuilder::with_capacity(capacity)),
            DataType::Timestamp(TimeUnit::Millisecond, _) => {
                Self::Timestamp(TimestampMillisecondBuilder::with_capacity(capacity))
            }
            other => {
                return Err(ArrowError::NotYetImplemented(format!(
                    "exact arrow unsupported arrow type {other:?}"
                )));
            }
        })
    }

    fn append_null(&mut self) -> Result<(), ArrowError> {
        match self {
            Self::String(b) => b.append_null(),
            Self::Int8(b) => b.append_null(),
            Self::Int16(b) => b.append_null(),
            Self::Int32(b) => b.append_null(),
            Self::Int64(b) => b.append_null(),
            Self::Float32(b) => b.append_null(),
            Self::Float64(b) => b.append_null(),
            Self::Boolean(b) => b.append_null(),
            Self::Timestamp(b) => b.append_null(),
        };
        Ok(())
    }

    fn finish(self) -> ArrayRef {
        match self {
            Self::String(mut b) => Arc::new(b.finish()),
            Self::Int8(mut b) => Arc::new(b.finish()),
            Self::Int16(mut b) => Arc::new(b.finish()),
            Self::Int32(mut b) => Arc::new(b.finish()),
            Self::Int64(mut b) => Arc::new(b.finish()),
            Self::Float32(mut b) => Arc::new(b.finish()),
            Self::Float64(mut b) => Arc::new(b.finish()),
            Self::Boolean(mut b) => Arc::new(b.finish()),
            Self::Timestamp(mut b) => Arc::new(b.finish()),
        }
    }
}

pub struct ExactArrowBuilders {
    schema: SchemaRef,
    builders: Vec<ColumnBuilder>,
    rows: usize,
}

impl ExactArrowBuilders {
    pub fn new(plan: &ExactArrowPlan, capacity: usize) -> Result<Self, ArrowError> {
        let mut builders = Vec::with_capacity(plan.schema.fields().len());
        for field in plan.schema.fields() {
            if field.name() == crate::converters::mfd_arrow::EMPTY_STRUCT_MARKER_FIELD {
                continue;
            }
            builders.push(ColumnBuilder::with_capacity(capacity, field.data_type())?);
        }
        Ok(Self {
            schema: plan.schema.clone(),
            builders,
            rows: 0,
        })
    }

    pub fn len(&self) -> usize {
        self.rows
    }

    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    pub fn finish(mut self) -> Result<RecordBatch, ArrowError> {
        if self.rows == 0 {
            return Err(ArrowError::InvalidArgumentError(
                "exact arrow batch has zero rows".to_string(),
            ));
        }
        let arrays: Vec<ArrayRef> = self.builders.drain(..).map(ColumnBuilder::finish).collect();
        let fields: Vec<Field> = self
            .schema
            .fields()
            .iter()
            .filter(|f| f.name() != crate::converters::mfd_arrow::EMPTY_STRUCT_MARKER_FIELD)
            .map(|f| f.as_ref().clone())
            .collect();
        let batch_schema = Arc::new(Schema::new(fields));
        RecordBatch::try_new(batch_schema, arrays)
    }
}

fn is_empty_value(value: &Value) -> bool {
    value.is_null() || matches!(value.as_str(), Some(s) if s.is_empty())
}

fn append_string(
    builder: &mut StringBuilder,
    value: &Value,
) -> Result<(), ExactArrowFallbackReason> {
    if let Some(s) = value.as_str() {
        builder.append_value(s);
        return Ok(());
    }
    if let Some(i) = value.as_i64() {
        builder.append_value(i.to_string());
        return Ok(());
    }
    if let Some(f) = value.as_f64() {
        builder.append_value(f.to_string());
        return Ok(());
    }
    if let Some(b) = value.as_bool() {
        builder.append_value(b.to_string());
        return Ok(());
    }
    Err(ExactArrowFallbackReason::TypeMismatch)
}

fn append_long(builder: &mut Int64Builder, value: &Value) -> Result<(), ExactArrowFallbackReason> {
    if let Some(i) = value.as_i64() {
        builder.append_value(i);
        return Ok(());
    }
    if let Some(s) = value.as_str() {
        if let Ok(i) = s.parse::<i64>() {
            builder.append_value(i);
            return Ok(());
        }
    }
    Err(ExactArrowFallbackReason::TypeMismatch)
}

fn append_int32(builder: &mut Int32Builder, value: &Value) -> Result<(), ExactArrowFallbackReason> {
    if let Some(i) = value.as_i64() {
        let i32v = i32::try_from(i).map_err(|_| ExactArrowFallbackReason::TypeMismatch)?;
        builder.append_value(i32v);
        return Ok(());
    }
    if let Some(s) = value.as_str() {
        let i = s
            .parse::<i32>()
            .map_err(|_| ExactArrowFallbackReason::TypeMismatch)?;
        builder.append_value(i);
        return Ok(());
    }
    Err(ExactArrowFallbackReason::TypeMismatch)
}

fn append_int16(builder: &mut Int16Builder, value: &Value) -> Result<(), ExactArrowFallbackReason> {
    if let Some(i) = value.as_i64() {
        let i16v = i16::try_from(i).map_err(|_| ExactArrowFallbackReason::TypeMismatch)?;
        builder.append_value(i16v);
        return Ok(());
    }
    if let Some(s) = value.as_str() {
        let i = s
            .parse::<i16>()
            .map_err(|_| ExactArrowFallbackReason::TypeMismatch)?;
        builder.append_value(i);
        return Ok(());
    }
    Err(ExactArrowFallbackReason::TypeMismatch)
}

fn append_int8(builder: &mut Int8Builder, value: &Value) -> Result<(), ExactArrowFallbackReason> {
    if let Some(i) = value.as_i64() {
        let i8v = i8::try_from(i).map_err(|_| ExactArrowFallbackReason::TypeMismatch)?;
        builder.append_value(i8v);
        return Ok(());
    }
    if let Some(s) = value.as_str() {
        let i = s
            .parse::<i8>()
            .map_err(|_| ExactArrowFallbackReason::TypeMismatch)?;
        builder.append_value(i);
        return Ok(());
    }
    Err(ExactArrowFallbackReason::TypeMismatch)
}

fn append_bool(
    builder: &mut BooleanBuilder,
    value: &Value,
) -> Result<(), ExactArrowFallbackReason> {
    if let Some(b) = value.as_bool() {
        builder.append_value(b);
        return Ok(());
    }
    if let Some(s) = value.as_str() {
        if s == "0" {
            builder.append_value(false);
            return Ok(());
        }
        if s == "1" {
            builder.append_value(true);
            return Ok(());
        }
        if let Ok(b) = s.parse::<bool>() {
            builder.append_value(b);
            return Ok(());
        }
    }
    if let Some(i) = value.as_i64() {
        if i == 0 || i == 1 {
            builder.append_value(i == 1);
            return Ok(());
        }
    }
    Err(ExactArrowFallbackReason::TypeMismatch)
}

fn append_double(
    builder: &mut Float64Builder,
    value: &Value,
) -> Result<(), ExactArrowFallbackReason> {
    if let Some(f) = value.as_f64() {
        builder.append_value(f);
        return Ok(());
    }
    if let Some(s) = value.as_str() {
        let f = s
            .parse::<f64>()
            .map_err(|_| ExactArrowFallbackReason::TypeMismatch)?;
        builder.append_value(f);
        return Ok(());
    }
    Err(ExactArrowFallbackReason::TypeMismatch)
}

fn append_float(
    builder: &mut Float32Builder,
    value: &Value,
) -> Result<(), ExactArrowFallbackReason> {
    if let Some(f) = value.as_f64() {
        builder.append_value(f as f32);
        return Ok(());
    }
    if let Some(s) = value.as_str() {
        let f = s
            .parse::<f32>()
            .map_err(|_| ExactArrowFallbackReason::TypeMismatch)?;
        builder.append_value(f);
        return Ok(());
    }
    Err(ExactArrowFallbackReason::TypeMismatch)
}

fn append_timestamp_millis(
    builder: &mut TimestampMillisecondBuilder,
    value: &Value,
) -> Result<(), ExactArrowFallbackReason> {
    let millis = Helpers::posix_seconds_from_json(value)
        .and_then(|secs| secs.checked_mul(1000))
        .ok_or(ExactArrowFallbackReason::TypeMismatch)?;
    builder.append_value(millis);
    Ok(())
}

fn append_date_column(
    builder: &mut TimestampMillisecondBuilder,
    col: &ExactColumnSpec,
    value: &Value,
) -> Result<(), ExactArrowFallbackReason> {
    let field_map = col
        .date_parse_map
        .as_ref()
        .ok_or(ExactArrowFallbackReason::BuilderError)?;
    let resolved = fast_set_date(&col.source_field, value, field_map.as_ref())
        .map_err(|_| ExactArrowFallbackReason::DateParseFailed)?;
    let millis = resolved
        .value
        .as_i64()
        .ok_or(ExactArrowFallbackReason::DateParseFailed)?;
    builder.append_value(millis);
    Ok(())
}

fn append_column_value(
    builder: &mut ColumnBuilder,
    col: &ExactColumnSpec,
    value: &Value,
) -> Result<(), ExactArrowFallbackReason> {
    match builder {
        ColumnBuilder::String(b) => append_string(b, value),
        ColumnBuilder::Int8(b) => append_int8(b, value),
        ColumnBuilder::Int16(b) => append_int16(b, value),
        ColumnBuilder::Int32(b) => append_int32(b, value),
        ColumnBuilder::Int64(b) => append_long(b, value),
        ColumnBuilder::Float32(b) => append_float(b, value),
        ColumnBuilder::Float64(b) => append_double(b, value),
        ColumnBuilder::Boolean(b) => append_bool(b, value),
        ColumnBuilder::Timestamp(b) => match col.data_type {
            ManifoldDataType::Date => append_date_column(b, col, value),
            ManifoldDataType::Timestamp | ManifoldDataType::TimestampMilli => {
                append_timestamp_millis(b, value)
            }
            _ => append_timestamp_millis(b, value),
        },
    }
}

fn resolve_column_value<'a>(
    col: &ExactColumnSpec,
    obj: &'a serde_json::Map<String, Value>,
) -> Result<Option<&'a Value>, ExactArrowFallbackReason> {
    match obj.get(&col.source_field) {
        Some(value) if is_empty_value(value) => {
            if col.nullable || col.default_value.is_some() {
                Ok(None)
            } else {
                Err(ExactArrowFallbackReason::MissingRequired)
            }
        }
        Some(value) => Ok(Some(value)),
        None => {
            if col.nullable || col.default_value.is_some() {
                Ok(None)
            } else {
                Err(ExactArrowFallbackReason::MissingRequired)
            }
        }
    }
}

/// Partition-local exact Arrow accumulator keyed by ingest partition hash.
pub struct ExactArrowPartition {
    pub plan: Arc<ExactArrowPlan>,
    pub builders: ExactArrowBuilders,
}

pub fn append_row_to_exact_partition<K>(
    partitions: &mut HashMap<K, ExactArrowPartition>,
    key: &K,
    plan: Arc<ExactArrowPlan>,
    source: &Value,
    unknown: UnknownJsonKeys,
    capacity_hint: usize,
) -> Result<(), ExactArrowFallbackReason>
where
    K: std::hash::Hash + Eq + Clone,
{
    if let Some(entry) = partitions.get_mut(key) {
        debug_assert!(Arc::ptr_eq(&entry.plan.schema, &plan.schema));
        return try_append_row(&plan, source, unknown, &mut entry.builders);
    }

    let mut builders = ExactArrowBuilders::new(plan.as_ref(), capacity_hint)
        .map_err(|_| ExactArrowFallbackReason::BuilderError)?;
    try_append_row(plan.as_ref(), source, unknown, &mut builders)?;
    partitions.insert(key.clone(), ExactArrowPartition { plan, builders });
    Ok(())
}

pub fn try_append_row(
    plan: &ExactArrowPlan,
    source: &Value,
    unknown: UnknownJsonKeys,
    builders: &mut ExactArrowBuilders,
) -> Result<(), ExactArrowFallbackReason> {
    let obj = source
        .as_object()
        .ok_or(ExactArrowFallbackReason::NotObject)?;

    for (field, value) in obj {
        if is_empty_value(value) {
            continue;
        }
        if plan.allowed_source_fields.contains(field) {
            continue;
        }
        match unknown {
            UnknownJsonKeys::Ignore => continue,
            UnknownJsonKeys::Miss => return Err(ExactArrowFallbackReason::TypeMismatch),
        }
    }

    if builders.builders.len() != plan.columns.len() {
        return Err(ExactArrowFallbackReason::BuilderError);
    }

    for (col, builder) in plan.columns.iter().zip(builders.builders.iter_mut()) {
        match resolve_column_value(col, obj) {
            Ok(Some(value)) => append_column_value(builder, col, value)?,
            Ok(None) => {
                if let Some(default) = col.default_value.as_ref() {
                    append_column_value(builder, col, default)?;
                } else {
                    builder
                        .append_null()
                        .map_err(|_| ExactArrowFallbackReason::BuilderError)?;
                }
            }
            Err(reason) => return Err(reason),
        }
    }

    builders.rows += 1;
    Ok(())
}

/// Validate required-field semantics using the same helper as fast ingest.
pub fn validate_exact_required_fields(
    fields: &HashMap<String, Metadata>,
    _source: &Value,
) -> Result<(), ExactArrowFallbackReason> {
    let mut template = serde_json::Map::new();
    for meta in fields.values() {
        if !meta.enabled || !meta.fields.is_empty() {
            continue;
        }
        let name = if meta.out_field_name.is_empty() {
            meta.source_field_name.clone()
        } else {
            meta.out_field_name.clone()
        };
        template.insert(name, Value::Null);
    }
    let message = Value::Object(template);
    validate_required_fields(fields, &message)
        .map_err(|_| ExactArrowFallbackReason::MissingRequired)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discover::date_formats::DateFormats;
    use crate::discover::{DateCandidate, DateParserKind};
    use crate::helpers::configuration::Config;
    use crate::ingest::fast_ingest::fast_path_ingest;

    fn identity_output(fields: &HashMap<String, Metadata>) -> Metadata {
        let mut meta = Metadata::new().unwrap();
        meta.fields = Box::new(fields.clone());
        meta
    }
    use crate::ingest::fast_ingest::DEFAULT_NESTED_MESSAGE;
    use crate::ingest_work::Ingest;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::json::ReaderBuilder as ArrowJsonReaderBuilder;
    use serde_json::json;
    use std::sync::Arc;

    fn flat_metadata() -> HashMap<String, Metadata> {
        let mut fields = HashMap::new();
        fields.insert(
            "id".to_string(),
            Metadata::new_with_type(ManifoldDataType::String, "id"),
        );
        fields.insert(
            "count".to_string(),
            Metadata::new_with_type(ManifoldDataType::Integer, "count"),
        );
        fields.insert(
            "active".to_string(),
            Metadata::new_with_type(ManifoldDataType::Boolean, "active"),
        );
        let mut fetch_time = Metadata::new_with_type(ManifoldDataType::Date, "fetch_time");
        fetch_time.date_candidate = Some(DateCandidate {
            check_count: 10,
            valid_count: 10,
            field: "fetch_time".to_string(),
            format: DateFormats::Iso8601_2.name().to_string(),
        });
        fetch_time.date_parser_kind = Some(DateParserKind::ZNoMsT);
        fetch_time.timezone = true;
        fields.insert("fetch_time".to_string(), fetch_time);
        fields
    }

    fn install_template(namespace: &str, fields: &HashMap<String, Metadata>) {
        let template = crate::ingest::fast_ingest::create_default_nested_message(fields);
        DEFAULT_NESTED_MESSAGE.insert(namespace.to_string(), Arc::new(template));
    }

    fn schema_for_fields(
        namespace: &str,
        fields: &HashMap<String, Metadata>,
    ) -> arrow::datatypes::SchemaRef {
        install_template(namespace, fields);
        let mut pipeline = crate::discover::PipelineMetadata::new(&Config::new());
        let mut ns_meta = Metadata::new_with_type(ManifoldDataType::Record, namespace);
        ns_meta.fields = Box::new(fields.clone());
        pipeline.metadata.insert(namespace.to_string(), ns_meta);
        Ingest::prepare_arrow_schema_with_metadata(&Config::new(), namespace, &pipeline)
            .expect("schema")
    }

    fn int_field(name: &str) -> Metadata {
        Metadata::new_with_type(ManifoldDataType::Integer, name)
    }

    fn string_field(name: &str) -> Metadata {
        Metadata::new_with_type(ManifoldDataType::String, name)
    }

    fn bool_field(name: &str) -> Metadata {
        Metadata::new_with_type(ManifoldDataType::Boolean, name)
    }

    #[test]
    fn eligible_flat_schema_is_detected() {
        let fields = flat_metadata();
        let schema = schema_for_fields("eligible_flat", &fields);
        assert!(plan_for_namespace(&fields, false, schema.clone()).is_some());
        assert!(
            plan_for_namespace(&fields, true, schema).is_some(),
            "flatten_events is a source transform; a flat dest schema must still Exact Arrow"
        );
    }

    #[test]
    fn iso8601_event_time_string_appends_to_timestamp_dest() {
        let mut fields = HashMap::new();
        fields.insert("id".to_string(), int_field("id"));
        fields.insert(
            "occurred_at".to_string(),
            Metadata::new_with_type(ManifoldDataType::Timestamp, "occurred_at"),
        );
        let schema = schema_for_fields("event_time_iso", &fields);
        let plan = plan_for_namespace(&fields, false, schema)
            .expect("timestamp dest from batch_time_fields is Exact Arrow");
        let row = json!({"id": 1, "occurred_at": "2024-01-15T12:34:56Z"});
        let mut builders = ExactArrowBuilders::new(&plan, 1).expect("builders");
        try_append_row(&plan, &row, UnknownJsonKeys::Miss, &mut builders)
            .expect("ISO-8601 event-time strings must Exact Arrow after dest timestamp inject");
        assert_eq!(builders.len(), 1);
        let batch = builders.finish().expect("batch");
        let idx = batch.schema().index_of("occurred_at").unwrap();
        let col = batch
            .column(idx)
            .as_any()
            .downcast_ref::<arrow::array::TimestampMillisecondArray>()
            .expect("timestamp millis");
        let expected = crate::helpers::Helpers::posix_seconds_from_str("2024-01-15T12:34:56Z")
            .and_then(|secs| secs.checked_mul(1000))
            .expect("event-time SoT");
        assert_eq!(col.value(0), expected);
    }

    #[test]
    fn timestamp_dest_uses_event_time_sot() {
        let prod = include_str!("exact_arrow.rs")
            .split("#[cfg(test)]")
            .next()
            .unwrap();
        assert!(
            prod.contains("Helpers::posix_seconds_from_json"),
            "Exact Arrow timestamp dest must use Helpers event-time parse, not a second ISO path"
        );
        assert!(!prod.contains("json_timestamp_millis"));
        assert!(!prod.contains("fast_parse_z_no_millis"));
        assert!(!prod.contains("fast_parse_offset_no_millis"));
    }

    #[test]
    fn nested_schema_is_ineligible() {
        let mut fields = HashMap::new();
        fields.insert("id".to_string(), int_field("id"));
        let mut nested = Metadata::new_with_type(ManifoldDataType::Record, "address");
        nested.fields.insert(
            "city".to_string(),
            Metadata::new_with_type(ManifoldDataType::String, "city"),
        );
        fields.insert("address".to_string(), nested);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("address", DataType::Utf8, true),
        ]));
        assert!(
            plan_for_namespace(&fields, false, schema).is_none(),
            "nested dest without flatten is not Exact Arrow"
        );
    }

    #[test]
    fn exact_arrow_matches_legacy_fast_path_for_flat_rows() {
        let namespace = "bench_flat";
        let fields = flat_metadata();
        install_template(namespace, &fields);

        let mut pipeline = crate::discover::PipelineMetadata::new(&Config::new());
        let mut ns_meta = Metadata::new_with_type(ManifoldDataType::Record, namespace);
        ns_meta.fields = Box::new(fields.clone());
        pipeline.metadata.insert(namespace.to_string(), ns_meta);
        let schema =
            Ingest::prepare_arrow_schema_with_metadata(&Config::new(), namespace, &pipeline)
                .expect("schema");

        let plan = plan_for_namespace(&fields, false, schema.clone()).expect("plan");
        let mut builders = ExactArrowBuilders::new(&plan, 4).expect("builders");

        let rows = vec![
            json!({"id":"a","count":1,"active":true,"fetch_time":"2026-01-01T00:00:00Z"}),
            json!({"id":"b","count":2,"active":false,"fetch_time":"2026-01-02T00:00:00Z"}),
        ];

        let mut legacy_values = Vec::new();
        for row in &rows {
            try_append_row(&plan, row, UnknownJsonKeys::Miss, &mut builders).expect("append");
            legacy_values.push(
                fast_path_ingest(
                    &Config::new(),
                    row,
                    &fields,
                    namespace,
                    false,
                    &identity_output(&fields),
                )
                .expect("legacy normalize"),
            );
        }

        let exact_batch = builders.finish().expect("exact batch");
        let legacy_refs: Vec<&Value> = legacy_values.iter().collect();
        let mut decoder = ArrowJsonReaderBuilder::new(schema).build_decoder().unwrap();
        decoder.serialize(&legacy_refs).unwrap();
        let legacy_batch = decoder.flush().unwrap().expect("legacy batch");

        assert_eq!(exact_batch.num_rows(), legacy_batch.num_rows());
        assert_eq!(exact_batch.num_columns(), legacy_batch.num_columns());
    }

    #[test]
    fn unknown_field_falls_back() {
        let fields = flat_metadata();
        let namespace = "bench_fallback";
        install_template(namespace, &fields);
        let mut pipeline = crate::discover::PipelineMetadata::new(&Config::new());
        let mut ns_meta = Metadata::new_with_type(ManifoldDataType::Record, namespace);
        ns_meta.fields = Box::new(fields.clone());
        pipeline.metadata.insert(namespace.to_string(), ns_meta);
        let schema =
            Ingest::prepare_arrow_schema_with_metadata(&Config::new(), namespace, &pipeline)
                .expect("schema");
        let plan = plan_for_namespace(&fields, false, schema).expect("plan");
        let mut builders = ExactArrowBuilders::new(&plan, 1).expect("builders");
        let row =
            json!({"id":"a","count":1,"active":true,"fetch_time":"2026-01-01T00:00:00Z","extra":1});
        let err = try_append_row(&plan, &row, UnknownJsonKeys::Miss, &mut builders).unwrap_err();
        assert_eq!(err, ExactArrowFallbackReason::TypeMismatch);
        assert_eq!(builders.len(), 0);
    }

    #[test]
    fn nested_site_and_mapped_append_after_flatten_and_evolution() {
        let namespace = "py_site_mapped";
        let mut fields = HashMap::new();
        fields.insert("id".to_string(), int_field("id"));
        fields.insert("detail_site".to_string(), string_field("detail_site"));
        let schema = schema_for_fields(namespace, &fields);
        let plan = plan_for_namespace(&fields, true, schema)
            .expect("flatten_events on a flat schema must still build an Exact Arrow plan");

        let nested = json!({
            "id": 1,
            "detail": {"site": "plant-a"},
            "mapped": true
        });
        let flat = prepare_exact_arrow_source(&nested, &fields, true)
            .expect("flatten")
            .into_owned();
        assert_eq!(flat["detail_site"], "plant-a");
        assert_eq!(flat["mapped"], true);

        let mut builders = ExactArrowBuilders::new(&plan, 1).expect("builders");
        let err = try_append_row(&plan, &flat, UnknownJsonKeys::Miss, &mut builders).unwrap_err();
        assert_eq!(err, ExactArrowFallbackReason::TypeMismatch);
        assert_eq!(builders.len(), 0);

        fields.insert("mapped".to_string(), bool_field("mapped"));
        let schema_v2 = schema_for_fields("py_site_mapped_v2", &fields);
        let plan_v2 = plan_for_namespace(&fields, true, schema_v2).expect("evolved plan");
        let mut builders = ExactArrowBuilders::new(&plan_v2, 1).expect("builders");
        try_append_row(&plan_v2, &flat, UnknownJsonKeys::Miss, &mut builders)
            .expect("Exact Arrow must append nested site + mapped:true after evolution");
        assert_eq!(builders.len(), 1);
    }

    #[test]
    fn dropped_source_column_is_ignored_on_append() {
        // DROP removes the field from output(); source JSON may still carry it.
        let mut id = int_field("id");
        id.field_id = 1;
        let mut fields = HashMap::new();
        fields.insert("id".to_string(), id);
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)
            .with_metadata(HashMap::from([(
                crate::compute::PARQUET_FIELD_ID.to_string(),
                "1".to_string(),
            )]))]));
        let plan = plan_for_namespace(&fields, false, schema).expect("plan after DROP name");
        assert!(!plan.allowed_source_fields.contains("name"));
        let row = json!({"id": 50001, "name": "user_50001"});
        let mut builders = ExactArrowBuilders::new(&plan, 1).expect("builders");
        let err = try_append_row(&plan, &row, UnknownJsonKeys::Miss, &mut builders).unwrap_err();
        assert_eq!(err, ExactArrowFallbackReason::TypeMismatch);
        try_append_row(&plan, &row, UnknownJsonKeys::Ignore, &mut builders)
            .expect("DROP leftovers ignored after dest fold is current");
        assert_eq!(builders.len(), 1);
    }

    #[test]
    fn plan_from_output_fold_drops_removed_field() {
        use crate::discover::schema_alter::{
            AlterColumn, AlterOrigin, CanonicalAlter, CommittedAlter, FlattenMode,
            MigrationDirection, MigrationId, OutputName,
        };

        let namespace = "drop_fold";
        let mut id = int_field("id");
        id.field_id = 1;
        let mut name = string_field("name");
        name.field_id = 2;
        let mut fields = HashMap::new();
        fields.insert("id".to_string(), id);
        fields.insert("name".to_string(), name);
        let mut pipeline = crate::discover::PipelineMetadata::new(&Config::new());
        pipeline.flattened = false;
        let mut ns_meta = Metadata::new_with_type(ManifoldDataType::Record, namespace);
        ns_meta.fields = Box::new(fields);
        pipeline.metadata.insert(namespace.to_string(), ns_meta);
        pipeline.alters.insert(
            namespace.to_string(),
            vec![CommittedAlter {
                origin: AlterOrigin {
                    migration: MigrationId::new("m"),
                    direction: MigrationDirection::Up,
                },
                seq: 0,
                alter: CanonicalAlter::Drop {
                    column: AlterColumn {
                        name: OutputName::parse_sql(FlattenMode::Nested, "name").unwrap(),
                        id: 2,
                        ty: ManifoldDataType::String,
                    },
                },
            }],
        );
        assert!(pipeline.metadata[namespace].fields.contains_key("name"));
        assert!(!pipeline
            .output(namespace)
            .expect("fold")
            .fields
            .contains_key("name"));

        install_template(
            namespace,
            pipeline.output(namespace).unwrap().fields.as_ref(),
        );
        let schema =
            Ingest::prepare_arrow_schema_with_metadata(&Config::new(), namespace, &pipeline)
                .expect("schema");
        let mut cache = HashMap::new();
        let plan = resolve_cached_exact_plan(
            &mut cache,
            namespace,
            "1",
            &Config::new(),
            &pipeline,
            false,
            schema,
        )
        .expect("plan from output()");
        assert!(!plan.allowed_source_fields.contains("name"));
        assert_eq!(
            plan.columns
                .iter()
                .map(|col| col.out_field_name.as_str())
                .collect::<Vec<_>>(),
            vec!["id"]
        );
    }

    #[test]
    fn date_dest_type_mismatch_fast_ingest_sibling_then_exact_arrow() {
        use crate::discover::evolution::Evolution;
        let namespace = "date_sibling";
        let mut when = Metadata::new_with_type(ManifoldDataType::Date, "when");
        when.date_candidate = Some(DateCandidate {
            check_count: 10,
            valid_count: 10,
            field: "when".to_string(),
            format: DateFormats::Iso8601_2.name().to_string(),
        });
        when.date_parser_kind = Some(DateParserKind::ZNoMsT);
        when.evolution.insert(
            "when_string".to_string(),
            Evolution {
                type_string: ManifoldDataType::String,
                new_field: "when_string".to_string(),
                sovled: true,
            },
        );
        let mut fields = HashMap::new();
        fields.insert("when".to_string(), when);
        fields.insert(
            "when_string".to_string(),
            Metadata::new_with_type(ManifoldDataType::String, "when_string"),
        );
        let schema = schema_for_fields(namespace, &fields);
        let plan = plan_for_namespace(&fields, false, schema).expect("sibling dest is Exact Arrow");
        let row = json!({"when": "20mm"});
        let mut builders = ExactArrowBuilders::new(&plan, 1).expect("builders");
        assert!(
            try_append_row(&plan, &row, UnknownJsonKeys::Miss, &mut builders).is_err(),
            "unparseable Date dest is not Exact Arrow"
        );
        let coerced = fast_path_ingest(
            &Config::new(),
            &row,
            &fields,
            namespace,
            false,
            &identity_output(&fields),
        )
        .expect("fast ingest applies published sibling");
        assert_eq!(coerced.get("when_string"), Some(&json!("20mm")));
        try_append_row(&plan, &coerced, UnknownJsonKeys::Miss, &mut builders)
            .expect("coerced sibling JSON must Exact Arrow without slow ingest");
        assert_eq!(builders.len(), 1);
    }

    #[test]
    fn committed_evolution_history_is_still_exact_arrow() {
        use crate::discover::evolution::Evolution;
        let mut amount = int_field("amount");
        amount.evolution.insert(
            "amount_string".to_string(),
            Evolution {
                type_string: ManifoldDataType::String,
                new_field: "amount_string".to_string(),
                sovled: true,
            },
        );
        let mut fields = HashMap::new();
        fields.insert("id".to_string(), int_field("id"));
        fields.insert("amount".to_string(), amount);
        let schema = schema_for_fields("merge_hist", &fields);
        let plan = plan_for_namespace(&fields, false, schema).expect(
            "committed dest fold keeps Exact Arrow; evolution history is not a second encoder",
        );
        assert!(!plan.allowed_source_fields.contains("amount_string"));
        let row = json!({"id": 1, "amount": 10, "amount_string": "10"});
        let mut builders = ExactArrowBuilders::new(&plan, 1).expect("builders");
        try_append_row(&plan, &row, UnknownJsonKeys::Ignore, &mut builders)
            .expect("MERGE leftover sibling ignored after dest fold is current");
        assert_eq!(builders.len(), 1);
    }

    #[test]
    fn flatten_nested_dest_plans_from_published_leaves() {
        let namespace = "slow_flatten";
        let mut user = Metadata::new_with_type(ManifoldDataType::Record, "user");
        user.fields.insert("name".to_string(), string_field("name"));
        let mut dest = Metadata::new().unwrap();
        dest.fields.insert("id".to_string(), int_field("id"));
        dest.fields
            .insert("amount".to_string(), int_field("amount"));
        dest.fields.insert("user".to_string(), user);

        let mut pipeline = crate::discover::PipelineMetadata::new(&Config::new());
        pipeline.flattened = true;
        pipeline.metadata.insert(namespace.to_string(), dest);
        let published = pipeline
            .output_metadata(namespace)
            .expect("published flatten dest");
        assert!(
            published.fields.contains_key("user_name"),
            "flatten dest leaves are user_name, not nested user"
        );
        let schema =
            Ingest::prepare_arrow_schema_with_metadata(&Config::new(), namespace, &pipeline)
                .expect("schema");
        let plan = resolve_cached_exact_plan(
            &mut HashMap::new(),
            namespace,
            "1",
            &Config::new(),
            &pipeline,
            true,
            schema,
        )
        .expect("flatten_events plans from published dest leaves");
        assert!(plan.allowed_source_fields.contains("user_name"));
        assert!(!plan.allowed_source_fields.contains("user"));

        let nested = json!({"id": 1, "amount": 10, "user": {"name": "user_1"}});
        let dest = pipeline.output(namespace).expect("dest");
        let flat = prepare_exact_arrow_source(&nested, dest.fields.as_ref(), true)
            .expect("flatten")
            .into_owned();
        assert_eq!(flat["user_name"], "user_1");
        let mut builders = ExactArrowBuilders::new(&plan, 1).expect("builders");
        try_append_row(&plan, &flat, UnknownJsonKeys::Miss, &mut builders)
            .expect("flattened nested JSON must Exact Arrow");
        assert_eq!(builders.len(), 1);
    }

    #[test]
    fn flatten_plan_reads_out_field_name() {
        let mut name = string_field("name");
        name.source_field_name = "name".to_string();
        name.out_field_name = "display_name".to_string();
        let mut fields = HashMap::new();
        fields.insert("id".to_string(), int_field("id"));
        fields.insert("name".to_string(), name);
        let schema = Arc::new(Schema::new(vec![
            Field::new("display_name", DataType::Utf8, true),
            Field::new("id", DataType::Int32, true),
        ]));
        let plan = plan_for_namespace(&fields, true, schema).expect("plan");
        let display = plan
            .columns
            .iter()
            .find(|col| col.out_field_name == "display_name")
            .expect("display_name");
        assert_eq!(display.source_field, "display_name");
    }

    #[test]
    fn cached_plan_hits_after_first_miss() {
        let namespace = "cache_hit";
        let fields = flat_metadata();
        install_template(namespace, &fields);
        let mut pipeline = crate::discover::PipelineMetadata::new(&Config::new());
        let mut ns_meta = Metadata::new_with_type(ManifoldDataType::Record, namespace);
        ns_meta.fields = Box::new(fields.clone());
        pipeline.metadata.insert(namespace.to_string(), ns_meta);
        let schema =
            Ingest::prepare_arrow_schema_with_metadata(&Config::new(), namespace, &pipeline)
                .expect("schema");

        ingest_profile::reset_profile_counters();
        let mut cache = HashMap::new();
        let p1 = resolve_cached_exact_plan(
            &mut cache,
            namespace,
            "1",
            &Config::new(),
            &pipeline,
            false,
            schema.clone(),
        )
        .expect("plan");
        let p2 = resolve_cached_exact_plan(
            &mut cache,
            namespace,
            "1",
            &Config::new(),
            &pipeline,
            false,
            schema,
        )
        .expect("plan");
        assert!(Arc::ptr_eq(&p1, &p2));
        let snap = ingest_profile::snapshot();
        assert_eq!(snap.exact_plan_ns > 0, true, "first resolve builds plan");
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn cached_plan_misses_when_schema_version_changes() {
        let namespace = "cache_version";
        let mut fields = flat_metadata();
        install_template(namespace, &fields);
        let mut pipeline = crate::discover::PipelineMetadata::new(&Config::new());
        let mut ns_meta = Metadata::new_with_type(ManifoldDataType::Record, namespace);
        ns_meta.fields = Box::new(fields.clone());
        pipeline.metadata.insert(namespace.to_string(), ns_meta);
        let schema_v1 =
            Ingest::prepare_arrow_schema_with_metadata(&Config::new(), namespace, &pipeline)
                .expect("schema");

        let mut cache = HashMap::new();
        let p1 = resolve_cached_exact_plan(
            &mut cache,
            namespace,
            "1",
            &Config::new(),
            &pipeline,
            false,
            schema_v1.clone(),
        )
        .expect("plan v1");

        fields.insert(
            "new_col".to_string(),
            Metadata::new_with_type(ManifoldDataType::String, "new_col"),
        );
        let mut pipeline2 = crate::discover::PipelineMetadata::new(&Config::new());
        let mut ns_meta2 = Metadata::new_with_type(ManifoldDataType::Record, namespace);
        ns_meta2.fields = Box::new(fields.clone());
        pipeline2.metadata.insert(namespace.to_string(), ns_meta2);
        let schema_v2 =
            Ingest::prepare_arrow_schema_with_metadata(&Config::new(), namespace, &pipeline2)
                .expect("schema v2");

        let p2 = resolve_cached_exact_plan(
            &mut cache,
            namespace,
            "2",
            &Config::new(),
            &pipeline2,
            false,
            schema_v2,
        )
        .expect("plan v2");
        assert!(!Arc::ptr_eq(&p1, &p2));
        assert_eq!(cache.len(), 2);
        assert!(p2.columns.iter().any(|c| c.source_field == "new_col"));
    }

    #[test]
    fn plan_binds_renamed_dest_field_from_out_field_name() {
        let mut name = Metadata::new_with_type(ManifoldDataType::String, "name");
        name.source_field_name = "name".to_string();
        name.out_field_name = "display_name".to_string();
        name.field_id = 4;
        let mut id = Metadata::new_with_type(ManifoldDataType::Integer, "id");
        id.field_id = 1;
        let mut fields = HashMap::new();
        fields.insert("name".to_string(), name);
        fields.insert("id".to_string(), id);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true).with_metadata(HashMap::from([(
                crate::compute::PARQUET_FIELD_ID.to_string(),
                "1".to_string(),
            )])),
            Field::new("display_name", DataType::Utf8, true).with_metadata(HashMap::from([(
                crate::compute::PARQUET_FIELD_ID.to_string(),
                "4".to_string(),
            )])),
        ]));
        let plan = plan_for_namespace(&fields, false, schema).expect("plan");
        let display = plan
            .columns
            .iter()
            .find(|col| col.out_field_name == "display_name")
            .expect("display_name");
        assert_eq!(display.source_field, "name");
        assert!(plan.allowed_source_fields.contains("name"));
        assert_eq!(
            plan.columns
                .iter()
                .map(|col| col.out_field_name.as_str())
                .collect::<Vec<_>>(),
            vec!["id", "display_name"]
        );
    }

    #[test]
    fn plan_columns_follow_published_schema_not_leftover_source_fields() {
        let mut fields = HashMap::new();
        fields.insert("id".to_string(), int_field("id"));
        fields.insert("name".to_string(), string_field("name"));
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
        let plan = plan_for_namespace(&fields, false, schema)
            .expect("published Arrow schema is dest SoT; leftover source keys are not columns");
        assert_eq!(plan.columns.len(), 1);
        assert_eq!(plan.columns[0].out_field_name, "id");
        assert!(!plan.allowed_source_fields.contains("name"));
    }

    #[test]
    fn plan_skips_dest_only_derived_columns() {
        let mut amount = Metadata::new_with_type(ManifoldDataType::Long, "amount");
        amount.field_id = 2;
        let mut gbp = Metadata::new_with_type(ManifoldDataType::Double, "amount_gbp");
        gbp.field_id = 99;
        gbp.source_field_name.clear();
        let mut fields = HashMap::new();
        fields.insert("amount".to_string(), amount);
        fields.insert("amount_gbp".to_string(), gbp);
        let schema = Arc::new(Schema::new(vec![
            Field::new("amount", DataType::Int64, true).with_metadata(HashMap::from([(
                crate::compute::PARQUET_FIELD_ID.to_string(),
                "2".to_string(),
            )])),
            Field::new("amount_gbp", DataType::Float64, true).with_metadata(HashMap::from([(
                crate::compute::PARQUET_FIELD_ID.to_string(),
                "99".to_string(),
            )])),
        ]));
        let plan = plan_for_namespace(&fields, false, schema).expect("plan");
        assert_eq!(plan.columns.len(), 2);
        assert_eq!(plan.schema.fields().len(), 2);
        assert_eq!(plan.columns[0].out_field_name, "amount");
        assert_eq!(plan.columns[1].out_field_name, "amount_gbp");
        assert!(plan.columns[1].source_field.is_empty());
        assert!(!plan.allowed_source_fields.contains("amount_gbp"));
    }

    #[test]
    fn cached_plan_isolated_per_namespace() {
        let fields_a = flat_metadata();
        let fields_b = {
            let mut f = HashMap::new();
            f.insert(
                "x".to_string(),
                Metadata::new_with_type(ManifoldDataType::Long, "x"),
            );
            f
        };
        let ns_a = "ns_a";
        let ns_b = "ns_b";
        install_template(ns_a, &fields_a);
        install_template(ns_b, &fields_b);

        let mut pipeline = crate::discover::PipelineMetadata::new(&Config::new());
        for (ns, fields) in [(ns_a, &fields_a), (ns_b, &fields_b)] {
            let mut ns_meta = Metadata::new_with_type(ManifoldDataType::Record, ns);
            ns_meta.fields = Box::new(fields.clone());
            pipeline.metadata.insert(ns.to_string(), ns_meta);
        }
        let schema_a =
            Ingest::prepare_arrow_schema_with_metadata(&Config::new(), ns_a, &pipeline).unwrap();
        let schema_b =
            Ingest::prepare_arrow_schema_with_metadata(&Config::new(), ns_b, &pipeline).unwrap();

        let mut cache = HashMap::new();
        let plan_a = resolve_cached_exact_plan(
            &mut cache,
            ns_a,
            "1",
            &Config::new(),
            &pipeline,
            false,
            schema_a,
        )
        .expect("plan a");
        let plan_b = resolve_cached_exact_plan(
            &mut cache,
            ns_b,
            "1",
            &Config::new(),
            &pipeline,
            false,
            schema_b,
        )
        .expect("plan b");
        assert!(!Arc::ptr_eq(&plan_a, &plan_b));
        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn schema_version_in_partition_key_isolates_evolved_batches() {
        let ns = "evo_partition";
        let mut fields = flat_metadata();
        install_template(ns, &fields);
        let mut partitions: HashMap<(String, String), ExactArrowPartition> = HashMap::new();
        let mut pipeline = crate::discover::PipelineMetadata::new(&Config::new());
        let mut ns_meta = Metadata::new_with_type(ManifoldDataType::Record, ns);
        ns_meta.fields = Box::new(fields.clone());
        pipeline.metadata.insert(ns.to_string(), ns_meta);
        let schema_v1 =
            Ingest::prepare_arrow_schema_with_metadata(&Config::new(), ns, &pipeline).unwrap();
        let mut cache = HashMap::new();
        let plan_v1 = resolve_cached_exact_plan(
            &mut cache,
            ns,
            "1",
            &Config::new(),
            &pipeline,
            false,
            schema_v1,
        )
        .unwrap();
        let row = json!({"id":"a","count":1,"active":true,"fetch_time":"2026-01-01T00:00:00Z"});
        append_row_to_exact_partition(
            &mut partitions,
            &("sink".to_string(), "1".to_string()),
            Arc::clone(&plan_v1),
            &row,
            UnknownJsonKeys::Miss,
            4,
        )
        .unwrap();

        fields.insert(
            "extra".to_string(),
            Metadata::new_with_type(ManifoldDataType::String, "extra"),
        );
        let mut pipeline2 = crate::discover::PipelineMetadata::new(&Config::new());
        let mut ns_meta2 = Metadata::new_with_type(ManifoldDataType::Record, ns);
        ns_meta2.fields = Box::new(fields.clone());
        pipeline2.metadata.insert(ns.to_string(), ns_meta2);
        let schema_v2 =
            Ingest::prepare_arrow_schema_with_metadata(&Config::new(), ns, &pipeline2).unwrap();
        let plan_v2 = resolve_cached_exact_plan(
            &mut cache,
            ns,
            "2",
            &Config::new(),
            &pipeline2,
            false,
            schema_v2,
        )
        .unwrap();
        append_row_to_exact_partition(
            &mut partitions,
            &("sink".to_string(), "2".to_string()),
            plan_v2,
            &row,
            UnknownJsonKeys::Miss,
            4,
        )
        .unwrap();

        assert_eq!(partitions.len(), 2);
        assert_eq!(
            partitions[&("sink".to_string(), "1".to_string())]
                .builders
                .len(),
            1
        );
        assert_eq!(
            partitions[&("sink".to_string(), "2".to_string())]
                .builders
                .len(),
            1
        );
    }

    #[test]
    fn metadata_snapshot_tracks_schema_version_bumps() {
        use crate::{metadata_test_lock, METADATA};

        let _guard = metadata_test_lock();
        let ns = "metadata_version";
        let mut fields = flat_metadata();
        install_template(ns, &fields);
        let mut pipeline = crate::discover::PipelineMetadata::new(&Config::new());
        let mut ns_meta = Metadata::new_with_type(ManifoldDataType::Record, ns);
        ns_meta.fields = Box::new(fields.clone());
        pipeline.metadata.insert(ns.to_string(), ns_meta);
        let _schema_v1 =
            Ingest::prepare_arrow_schema_with_metadata(&Config::new(), ns, &pipeline).unwrap();

        let mut snapshot = METADATA.load().clone();
        METADATA.store(Arc::new(pipeline));
        let mut versions = HashMap::new();
        let v1 = crate::ingest_work::namespace_schema_version(ns);
        crate::ingest_work::refresh_metadata_snapshot_for_namespace(
            ns,
            &mut snapshot,
            &mut versions,
        );
        assert_eq!(versions.get(ns), Some(&v1));

        fields.insert(
            "extra".to_string(),
            Metadata::new_with_type(ManifoldDataType::String, "extra"),
        );
        let mut pipeline2 = crate::discover::PipelineMetadata::new(&Config::new());
        let mut ns_meta2 = Metadata::new_with_type(ManifoldDataType::Record, ns);
        ns_meta2.fields = Box::new(fields);
        pipeline2.metadata.insert(ns.to_string(), ns_meta2);
        METADATA.store(Arc::new(pipeline2));
        let _schema_v2 =
            Ingest::prepare_arrow_schema_with_metadata(&Config::new(), ns, &METADATA.load())
                .unwrap();

        let v2 = crate::ingest_work::namespace_schema_version(ns);
        assert!(v2 > v1);
        crate::ingest_work::refresh_metadata_snapshot_for_namespace(
            ns,
            &mut snapshot,
            &mut versions,
        );
        assert_eq!(versions.get(ns), Some(&v2));
        assert!(snapshot
            .metadata
            .get(ns)
            .unwrap()
            .fields
            .contains_key("extra"));
    }
}
