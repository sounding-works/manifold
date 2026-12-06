//! One winner test. Callers do not compare tokens themselves.
//!
//! Newtypes live here. `WalRowMeta` / `CdcEvent` in `cdc.rs` use them.
//! Empty [`OrderToken`] is unrepresentable.

use arrow::array::{Array, ArrayRef, BinaryArray, Int32Array, Int64Array, LargeBinaryArray};
use arrow::datatypes::{DataType, Field};
use serde::de::{self, Deserializer, Visitor};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::sync::Arc;

/// Iceberg side-file shard count. Query and the writer share this bound.
pub const ICEBERG_CDC_STATE_SHARDS: u8 = 64;

/// One Arrow / SQL spelling of `(MutationKind, OrderToken, Tie)`.
pub const CDC_MUTATION_COL: &str = "_mfd_cdc_mutation";
pub const CDC_ORDER_COL: &str = "_mfd_cdc_order";
pub const CDC_SEQ_COL: &str = "_mfd_cdc_seq";
pub const CDC_ORD_COL: &str = "_mfd_cdc_ord";
pub const CDC_ROW_COL: &str = "_mfd_cdc_row";

/// Physical type of one P5 column. Arrow `Field` builders and SQL DDL map this.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum P5PhysicalType {
    Int32,
    Int64,
    Binary,
}

/// The only P5 column list. Query sidecar and changelog encode iterate this.
pub const P5_COLUMNS: [(&str, P5PhysicalType); 5] = [
    (CDC_MUTATION_COL, P5PhysicalType::Int32),
    (CDC_ORDER_COL, P5PhysicalType::Binary),
    (CDC_SEQ_COL, P5PhysicalType::Int64),
    (CDC_ORD_COL, P5PhysicalType::Int32),
    (CDC_ROW_COL, P5PhysicalType::Int64),
];

/// Arrow type of one P5 physical type. Iceberg Binary may scan as LargeBinary.
pub fn p5_arrow_type(ty: P5PhysicalType) -> DataType {
    match ty {
        P5PhysicalType::Int32 => DataType::Int32,
        P5PhysicalType::Int64 => DataType::Int64,
        P5PhysicalType::Binary => DataType::Binary,
    }
}

/// The only P5 Field list. Query sidecar and changelog encode use this.
pub fn p5_fields() -> Vec<Field> {
    P5_COLUMNS
        .iter()
        .map(|(name, ty)| Field::new(*name, p5_arrow_type(*ty), false))
        .collect()
}

/// True when `name` is one of [`P5_COLUMNS`].
pub fn is_p5_column(name: &str) -> bool {
    P5_COLUMNS.iter().any(|(col, _)| *col == name)
}

/// Order + tie names warehouse apply writes. Mutation is the apply projection, not these columns.
pub fn p5_apply_columns() -> impl Iterator<Item = &'static str> {
    P5_COLUMNS
        .iter()
        .map(|(name, _)| *name)
        .filter(|name| *name != CDC_MUTATION_COL)
}

/// P5 sidecar arrays in [`P5_COLUMNS`] order.
pub fn p5_sidecar_columns(
    mutation: Int32Array,
    order: BinaryArray,
    seq: Int64Array,
    ord: Int32Array,
    row: Int64Array,
) -> [ArrayRef; 5] {
    [
        Arc::new(mutation),
        Arc::new(order),
        Arc::new(seq),
        Arc::new(ord),
        Arc::new(row),
    ]
}

/// Order-token bytes from P5 Binary, or Iceberg-scan LargeBinary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct P5OrderDecodeError;

impl fmt::Display for P5OrderDecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{CDC_ORDER_COL} must be Binary or LargeBinary")
    }
}

impl std::error::Error for P5OrderDecodeError {}

/// P5 signed integers. Ties that do not fit fail closed at encode, not wrap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct P5TieOverflow;

impl fmt::Display for P5TieOverflow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CDC tie does not fit the P5 signed integer columns")
    }
}

impl std::error::Error for P5TieOverflow {}

pub fn p5_tie_seq(seq: u64) -> Result<i64, P5TieOverflow> {
    i64::try_from(seq).map_err(|_| P5TieOverflow)
}

pub fn p5_tie_ord(ordinal: u32) -> Result<i32, P5TieOverflow> {
    i32::try_from(ordinal).map_err(|_| P5TieOverflow)
}

pub fn p5_tie_row(row: u64) -> Result<i64, P5TieOverflow> {
    i64::try_from(row).map_err(|_| P5TieOverflow)
}

pub fn p5_order_bytes(col: &dyn Array, row: usize) -> Result<&[u8], P5OrderDecodeError> {
    if let Some(arr) = col.as_any().downcast_ref::<BinaryArray>() {
        return Ok(arr.value(row));
    }
    if let Some(arr) = col.as_any().downcast_ref::<LargeBinaryArray>() {
        return Ok(arr.value(row));
    }
    Err(P5OrderDecodeError)
}

/// `MutationKind` Arrow / SQL integer. Not an apply-projection 0/1.
pub const MUTATION_SNAPSHOT: i32 = 1;
pub const MUTATION_INSERT: i32 = 2;
pub const MUTATION_UPDATE: i32 = 3;
pub const MUTATION_DELETE: i32 = 4;

/// WAL address tie. A later `(seq, ordinal, row)` wins when tokens are equal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Tie {
    pub seq: u64,
    pub ordinal: u32,
    pub row: u64,
}

/// Non-empty order token. Bytewise [`Ord`]. Width is checked at `WalPartMeta::cdc`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct OrderToken(Vec<u8>);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmptyOrderToken;

impl fmt::Display for EmptyOrderToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CDC order token must be non-empty")
    }
}

impl std::error::Error for EmptyOrderToken {}

impl OrderToken {
    pub fn new(bytes: Vec<u8>) -> Result<Self, EmptyOrderToken> {
        if bytes.is_empty() {
            Err(EmptyOrderToken)
        } else {
            Ok(Self(bytes))
        }
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }
}

impl TryFrom<Vec<u8>> for OrderToken {
    type Error = EmptyOrderToken;

    fn try_from(bytes: Vec<u8>) -> Result<Self, Self::Error> {
        Self::new(bytes)
    }
}

impl TryFrom<&[u8]> for OrderToken {
    type Error = EmptyOrderToken;

    fn try_from(bytes: &[u8]) -> Result<Self, Self::Error> {
        Self::new(bytes.to_vec())
    }
}

impl AsRef<[u8]> for OrderToken {
    fn as_ref(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl<'de> Deserialize<'de> for OrderToken {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct BytesVisitor;
        impl<'de> Visitor<'de> for BytesVisitor {
            type Value = OrderToken;

            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a non-empty CDC order token")
            }

            fn visit_bytes<E: de::Error>(self, v: &[u8]) -> Result<Self::Value, E> {
                OrderToken::new(v.to_vec()).map_err(E::custom)
            }

            fn visit_byte_buf<E: de::Error>(self, v: Vec<u8>) -> Result<Self::Value, E> {
                OrderToken::new(v).map_err(E::custom)
            }

            fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut bytes = Vec::new();
                while let Some(b) = seq.next_element::<u8>()? {
                    bytes.push(b);
                }
                OrderToken::new(bytes).map_err(de::Error::custom)
            }
        }
        deserializer.deserialize_byte_buf(BytesVisitor)
    }
}

/// Source-defined equality token. Empty is allowed; it is not an order token.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct EventId(Vec<u8>);

impl EventId {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }
}

impl From<Vec<u8>> for EventId {
    fn from(bytes: Vec<u8>) -> Self {
        Self::new(bytes)
    }
}

impl From<&[u8]> for EventId {
    fn from(bytes: &[u8]) -> Self {
        Self::new(bytes.to_vec())
    }
}

impl AsRef<[u8]> for EventId {
    fn as_ref(&self) -> &[u8] {
        self.as_bytes()
    }
}

/// Ingest batch id. None on `WalRowMeta` means unstamped. Zero is not a value.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct IngestBatchId(u64);

impl IngestBatchId {
    pub fn new(id: u64) -> Option<Self> {
        (id != 0).then_some(Self(id))
    }

    pub fn get(self) -> u64 {
        self.0
    }
}

/// Source transaction id, when the plugin sent one.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SourceTransactionId(Vec<u8>);

impl SourceTransactionId {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }
}

impl From<Vec<u8>> for SourceTransactionId {
    fn from(bytes: Vec<u8>) -> Self {
        Self::new(bytes)
    }
}

impl From<&[u8]> for SourceTransactionId {
    fn from(bytes: &[u8]) -> Self {
        Self::new(bytes.to_vec())
    }
}

impl AsRef<[u8]> for SourceTransactionId {
    fn as_ref(&self) -> &[u8] {
        self.as_bytes()
    }
}

/// Committed winner. The tie is kept.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredWinner {
    pub order: OrderToken,
    pub tie: Tie,
}

impl StoredWinner {
    pub fn new(order: OrderToken, tie: Tie) -> Self {
        Self { order, tie }
    }
}

/// Length-prefixed column name then value. Query and Iceberg share this.
pub fn encode_business_key(parts: &[(&[u8], &[u8])]) -> Vec<u8> {
    let mut out = Vec::new();
    for (name, value) in parts {
        write_len(&mut out, name.len());
        out.extend_from_slice(name);
        write_len(&mut out, value.len());
        out.extend_from_slice(value);
    }
    out
}

fn write_len(out: &mut Vec<u8>, len: usize) {
    out.extend_from_slice(&(len as u32).to_be_bytes());
}

/// Per-key reduction. A delete of a never-stored key is still a tombstone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Collapse {
    Upsert(StoredWinner),
    Tombstone { key: Vec<u8>, winner: StoredWinner },
}

/// Fold `incoming` against a stored incumbent. `incoming_delete` is the
/// candidate's mutation. `incumbent_tombstone` is whether the stored winner
/// was a tombstone. The incumbent is already `winner_of_set` of row and tomb.
pub fn collapse(
    incoming: &StoredWinner,
    incoming_delete: bool,
    incumbent: Option<&StoredWinner>,
    incumbent_tombstone: bool,
    key: Vec<u8>,
) -> Collapse {
    match incumbent {
        Some(inc) if !beats(incoming, inc) => {
            if incumbent_tombstone {
                Collapse::Tombstone {
                    key,
                    winner: inc.clone(),
                }
            } else {
                Collapse::Upsert(inc.clone())
            }
        }
        _ if incoming_delete => Collapse::Tombstone {
            key,
            winner: incoming.clone(),
        },
        _ => Collapse::Upsert(incoming.clone()),
    }
}

/// `candidate` replaces `incumbent` when its token is greater, or the tokens
/// match and its tie is later. An equal token and equal tie does not replace.
pub fn beats(candidate: &StoredWinner, incumbent: &StoredWinner) -> bool {
    match candidate.order.cmp(&incumbent.order) {
        std::cmp::Ordering::Greater => true,
        std::cmp::Ordering::Less => false,
        std::cmp::Ordering::Equal => candidate.tie > incumbent.tie,
    }
}

/// SQL text of [`beats`] on P5 column expressions. This is the only generator.
/// [`beats_as_sql`] evaluates these operators in Rust.
pub fn sql_beats(
    cand_tok: &str,
    cand_seq: &str,
    cand_ord: &str,
    cand_row: &str,
    inc_tok: &str,
    inc_seq: &str,
    inc_ord: &str,
    inc_row: &str,
) -> String {
    format!(
        "({cand_tok} > {inc_tok} OR ({cand_tok} = {inc_tok} AND ({cand_seq} > {inc_seq} OR ({cand_seq} = {inc_seq} AND ({cand_ord} > {inc_ord} OR ({cand_ord} = {inc_ord} AND {cand_row} > {inc_row}))))))"
    )
}

/// Rust evaluation of the [`sql_beats`] operators on P5 physical types.
/// Ties that do not fit signed SQL are not compared here; stamp must reject them.
pub fn beats_as_sql(candidate: &StoredWinner, incumbent: &StoredWinner) -> bool {
    let cand_tok = candidate.order.as_bytes();
    let inc_tok = incumbent.order.as_bytes();
    let cand_seq = candidate.tie.seq as i64;
    let inc_seq = incumbent.tie.seq as i64;
    let cand_ord = candidate.tie.ordinal as i32;
    let inc_ord = incumbent.tie.ordinal as i32;
    let cand_row = candidate.tie.row as i64;
    let inc_row = incumbent.tie.row as i64;
    cand_tok > inc_tok
        || (cand_tok == inc_tok
            && (cand_seq > inc_seq
                || (cand_seq == inc_seq
                    && (cand_ord > inc_ord || (cand_ord == inc_ord && cand_row > inc_row)))))
}

/// Row slot vs tombstone slot with no incoming event. A strictly stronger
/// tombstone is the incumbent. Equal winners keep the row.
pub fn stored_incumbent(
    row: Option<&StoredWinner>,
    tombstone: Option<&StoredWinner>,
) -> Option<(StoredWinner, bool)> {
    match (row, tombstone) {
        (None, None) => None,
        (Some(row), None) => Some((row.clone(), false)),
        (None, Some(tombstone)) => Some((tombstone.clone(), true)),
        (Some(row), Some(tombstone)) => {
            if beats(tombstone, row) {
                Some((tombstone.clone(), true))
            } else {
                Some((row.clone(), false))
            }
        }
    }
}

/// Winner of the row slot, the tombstone slot, and the incoming event.
/// Both stored slots take this winner. Row 10, tombstone 4, delete 7 stays 10.
pub fn winner_of_set(
    row: Option<&StoredWinner>,
    tombstone: Option<&StoredWinner>,
    incoming: &StoredWinner,
) -> StoredWinner {
    let mut winner = incoming.clone();
    if let Some(tombstone) = tombstone {
        if !beats(&winner, tombstone) {
            winner = tombstone.clone();
        }
    }
    if let Some(row) = row {
        if !beats(&winner, row) {
            winner = row.clone();
        }
    }
    winner
}

/// Insert half of a primary-key split. The delete half keeps `parent`.
pub fn derived_insert_event_id(parent: &EventId) -> EventId {
    let mut id = parent.as_bytes().to_vec();
    id.extend_from_slice(b"\0insert");
    EventId::new(id)
}

/// Which id a range pin must not split. A source transaction id wins when the
/// plugin sent one. Otherwise the ingest batch id is the boundary.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum RangeBoundary {
    Source(SourceTransactionId),
    Ingest(IngestBatchId),
}

pub fn range_boundary(
    source_transaction_id: Option<&SourceTransactionId>,
    ingest_batch_id: IngestBatchId,
) -> RangeBoundary {
    match source_transaction_id {
        Some(id) => RangeBoundary::Source(id.clone()),
        None => RangeBoundary::Ingest(ingest_batch_id),
    }
}

#[derive(Debug, Clone)]
pub struct CatalogEntry {
    pub seq: u64,
    pub boundaries: Vec<RangeBoundary>,
}

/// Assign the next sequence number. Callers serialize this so Iceberg and
/// warehouse publishes cannot share a seq.
pub fn append_entry(entries: &mut Vec<CatalogEntry>, boundaries: Vec<RangeBoundary>) -> u64 {
    let seq = entries.iter().map(|entry| entry.seq).max().unwrap_or(0) + 1;
    entries.push(CatalogEntry { seq, boundaries });
    seq
}

/// Slide a start entry back to the earliest first entry of every boundary id
/// that entry holds. The tip is not moved.
pub fn align_start(entries: &[CatalogEntry], chosen: u64) -> u64 {
    let Some(start) = entries.iter().find(|entry| entry.seq == chosen) else {
        return chosen;
    };
    start
        .boundaries
        .iter()
        .map(|boundary| {
            entries
                .iter()
                .filter(|entry| entry.boundaries.iter().any(|id| id == boundary))
                .map(|entry| entry.seq)
                .min()
                .unwrap_or(chosen)
        })
        .min()
        .unwrap_or(chosen)
}

/// Lowest cursor of the running computes. No compute means compaction is free.
pub fn global_min(cursors: &[u64]) -> Option<u64> {
    cursors.iter().copied().min()
}

/// A segment may be removed when no compute is running, or the global minimum
/// is already past that segment.
pub fn compaction_may_remove(minimum: Option<u64>, segment_seq: u64) -> bool {
    match minimum {
        None => true,
        Some(minimum) => segment_seq < minimum,
    }
}

fn stored(order: &[u8], row: u64) -> StoredWinner {
    StoredWinner {
        order: OrderToken::new(order.to_vec()).expect("test token"),
        tie: Tie {
            seq: 1,
            ordinal: 0,
            row,
        },
    }
}

/// Every rule in the CDC one model that is a pure function. DST and the crate
/// tests both call this, so the matrix cannot drift.
pub fn prove_matrix() -> Result<(), String> {
    let earlier = stored(b"\x07", 1);
    let later = stored(b"\x07", 2);
    if !beats(&later, &earlier) || beats(&earlier, &later) || beats(&earlier, &earlier) {
        return Err("equal token: later tie wins, equal tie does not replace".into());
    }
    let low = stored(b"\x04", 99);
    let high = stored(b"\x0a", 0);
    if !beats(&high, &low) || beats(&low, &high) {
        return Err("greater token wins".into());
    }
    let row = stored(b"\x0a", 1);
    let tomb = stored(b"\x04", 1);
    let delete = stored(b"\x07", 1);
    if winner_of_set(Some(&row), Some(&tomb), &delete) != row {
        return Err("row 10, tombstone 4, delete 7 keeps the row".into());
    }
    if winner_of_set(None, Some(&tomb), &delete) != delete {
        return Err("delete 7 beats tombstone 4 when no row is stored".into());
    }
    let tomb_high = stored(b"\x0a", 1);
    let row_low = stored(b"\x04", 1);
    if winner_of_set(Some(&row_low), Some(&tomb_high), &delete) != tomb_high {
        return Err("tombstone 10 beats delete 7 and row 4".into());
    }
    match stored_incumbent(Some(&row), Some(&tomb)) {
        Some((winner, false)) if winner == row => {}
        _ => return Err("row 10 beats tombstone 4 as the stored incumbent".into()),
    }
    match stored_incumbent(None, Some(&tomb_high)) {
        Some((winner, true)) if winner == tomb_high => {}
        _ => return Err("a tombstone with no row is the stored incumbent".into()),
    }
    let parent = EventId::from(&b"pg:1"[..]);
    let insert = derived_insert_event_id(&parent);
    if insert == parent
        || !insert.as_bytes().starts_with(parent.as_bytes())
        || derived_insert_event_id(&parent) != insert
    {
        return Err("insert event id is a stable suffix of the parent".into());
    }
    if OrderToken::new(Vec::new()).is_ok() {
        return Err("empty order token must be unrepresentable".into());
    }
    if OrderToken::new(b"\x00".to_vec()).is_err() {
        return Err("a one-byte token is valid".into());
    }
    if IngestBatchId::new(0).is_some() {
        return Err("ingest batch id 0 is unstamped, not a value".into());
    }
    if IngestBatchId::new(7).map(|id| id.get()) != Some(7) {
        return Err("a non-zero ingest batch id is stamped".into());
    }
    if range_boundary(
        Some(&SourceTransactionId::from(&b"tx"[..])),
        IngestBatchId::new(9).unwrap(),
    ) != RangeBoundary::Source(SourceTransactionId::from(&b"tx"[..]))
        || range_boundary(None, IngestBatchId::new(9).unwrap())
            != RangeBoundary::Ingest(IngestBatchId::new(9).unwrap())
    {
        return Err("source transaction id is the boundary when present".into());
    }
    let entries = vec![
        CatalogEntry {
            seq: 1,
            boundaries: vec![RangeBoundary::Source(SourceTransactionId::from(&b"A"[..]))],
        },
        CatalogEntry {
            seq: 2,
            boundaries: vec![RangeBoundary::Source(SourceTransactionId::from(&b"B"[..]))],
        },
        CatalogEntry {
            seq: 3,
            boundaries: vec![
                RangeBoundary::Source(SourceTransactionId::from(&b"A"[..])),
                RangeBoundary::Source(SourceTransactionId::from(&b"B"[..])),
            ],
        },
    ];
    if align_start(&entries, 3) != 1 {
        return Err("two tails rewind to the earliest first entry".into());
    }
    if align_start(&entries, 1) != 1 {
        return Err("a start on the first entry stays".into());
    }
    let mut published = Vec::new();
    let first = append_entry(
        &mut published,
        vec![RangeBoundary::Ingest(IngestBatchId::new(1).unwrap())],
    );
    let second = append_entry(
        &mut published,
        vec![RangeBoundary::Ingest(IngestBatchId::new(2).unwrap())],
    );
    if first != 1 || second != 2 || published.len() != 2 {
        return Err("catalog append assigns distinct increasing sequence numbers".into());
    }
    if align_start(&published, 2) != 2 {
        return Err("distinct ingest batch ids do not rewind together".into());
    }
    if global_min(&[20, 10, 15]) != Some(10) || global_min(&[]) != None {
        return Err("global minimum is the lowest cursor, or absent".into());
    }
    if compaction_may_remove(Some(10), 10) || !compaction_may_remove(Some(10), 9) {
        return Err("compaction waits until the minimum is past the segment".into());
    }
    if !compaction_may_remove(None, 99) {
        return Err("no running compute leaves compaction free".into());
    }
    let a = encode_business_key(&[(b"id", b"1")]);
    let b = encode_business_key(&[(b"id", b"2")]);
    if a == b || a == encode_business_key(&[(b"i", b"d1")]) {
        return Err("business-key encoding is one identity".into());
    }
    let tomb = collapse(&high, true, None, false, b"k".to_vec());
    match tomb {
        Collapse::Tombstone { winner, .. } if winner == high => {}
        _ => return Err("delete of a never-stored key is a tombstone".into()),
    }
    let blocked = collapse(&low, false, Some(&high), true, b"k".to_vec());
    match blocked {
        Collapse::Tombstone { winner, .. } if winner == high => {}
        _ => return Err("tombstone incumbent blocks an older upsert".into()),
    }
    let kept = collapse(&high, false, Some(&low), true, b"k".to_vec());
    match kept {
        Collapse::Upsert(winner) if winner == high => {}
        _ => return Err("newer upsert beats a tombstone incumbent".into()),
    }
    if beats_as_sql(&later, &earlier) != beats(&later, &earlier)
        || beats_as_sql(&earlier, &later) != beats(&earlier, &later)
        || beats_as_sql(&high, &low) != beats(&high, &low)
    {
        return Err("SQL operators on P5 physical types match beats".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matrix_covers_the_model() {
        prove_matrix().unwrap();
    }

    #[test]
    fn order_token_rejects_empty() {
        assert_eq!(OrderToken::new(Vec::new()).unwrap_err(), EmptyOrderToken);
        assert!(OrderToken::new(vec![0]).is_ok());
    }

    #[test]
    fn ingest_batch_id_zero_is_not_stamped() {
        assert_eq!(IngestBatchId::new(0), None);
        assert_eq!(IngestBatchId::new(1).unwrap().get(), 1);
    }

    #[test]
    fn sql_beats_is_the_sql_text_of_beats() {
        assert_eq!(
            sql_beats("c.t", "c.s", "c.o", "c.r", "i.t", "i.s", "i.o", "i.r"),
            "(c.t > i.t OR (c.t = i.t AND (c.s > i.s OR (c.s = i.s AND (c.o > i.o OR (c.o = i.o AND c.r > i.r))))))"
        );
    }

    #[test]
    fn is_p5_column_matches_p5_columns() {
        for (name, _) in P5_COLUMNS {
            assert!(is_p5_column(name));
        }
        assert!(!is_p5_column("_mfd_order_token"));
        assert_eq!(
            p5_apply_columns().collect::<Vec<_>>(),
            vec![CDC_ORDER_COL, CDC_SEQ_COL, CDC_ORD_COL, CDC_ROW_COL]
        );
        assert_eq!(p5_fields().len(), P5_COLUMNS.len());
    }

    #[test]
    fn p5_order_bytes_accepts_binary_and_large_binary() {
        let binary = BinaryArray::from_iter_values([b"ab".as_slice()]);
        let large = LargeBinaryArray::from_iter_values([b"cd".as_slice()]);
        assert_eq!(p5_order_bytes(&binary, 0).unwrap(), b"ab");
        assert_eq!(p5_order_bytes(&large, 0).unwrap(), b"cd");
        let wrong = Int32Array::from(vec![1]);
        assert_eq!(p5_order_bytes(&wrong, 0).unwrap_err(), P5OrderDecodeError);
    }

    #[test]
    fn p5_tie_integers_fail_closed_on_overflow() {
        assert_eq!(p5_tie_seq(i64::MAX as u64).unwrap(), i64::MAX);
        assert_eq!(
            p5_tie_seq((i64::MAX as u64) + 1).unwrap_err(),
            P5TieOverflow
        );
        assert_eq!(p5_tie_ord(i32::MAX as u32).unwrap(), i32::MAX);
        assert_eq!(
            p5_tie_ord((i32::MAX as u32) + 1).unwrap_err(),
            P5TieOverflow
        );
        assert_eq!(p5_tie_row(i64::MAX as u64).unwrap(), i64::MAX);
        assert_eq!(
            p5_tie_row((i64::MAX as u64) + 1).unwrap_err(),
            P5TieOverflow
        );
    }

    #[test]
    fn p5_columns_are_the_locked_spelling() {
        assert_eq!(
            P5_COLUMNS,
            [
                (CDC_MUTATION_COL, P5PhysicalType::Int32),
                (CDC_ORDER_COL, P5PhysicalType::Binary),
                (CDC_SEQ_COL, P5PhysicalType::Int64),
                (CDC_ORD_COL, P5PhysicalType::Int32),
                (CDC_ROW_COL, P5PhysicalType::Int64),
            ]
        );
    }

    #[test]
    fn beats_as_sql_matches_beats_on_random_pairs() {
        let mut x = 0x9E3779B97F4A7C15u64;
        let mut next = || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        for i in 0..256 {
            let width = (next() % 8 + 1) as usize;
            let cand_tok: Vec<u8> = (0..width).map(|_| next() as u8).collect();
            let inc_tok: Vec<u8> = if i % 4 == 0 {
                cand_tok.clone()
            } else {
                (0..width).map(|_| next() as u8).collect()
            };
            let candidate = StoredWinner::new(
                OrderToken::new(cand_tok).unwrap(),
                Tie {
                    seq: next() % (i64::MAX as u64),
                    ordinal: (next() % (i32::MAX as u64)) as u32,
                    row: next() % (i64::MAX as u64),
                },
            );
            let incumbent = StoredWinner::new(
                OrderToken::new(inc_tok).unwrap(),
                Tie {
                    seq: next() % (i64::MAX as u64),
                    ordinal: (next() % (i32::MAX as u64)) as u32,
                    row: next() % (i64::MAX as u64),
                },
            );
            assert_eq!(
                beats_as_sql(&candidate, &incumbent),
                beats(&candidate, &incumbent),
                "SQL operators on P5 physical types must match beats"
            );
        }
    }
}
