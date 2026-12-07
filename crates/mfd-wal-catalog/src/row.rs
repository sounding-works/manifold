use mfd_identity::{CatalogEpoch, NodeId, SegmentId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::CatalogError;
use crate::key::CompactionId;

pub const FORMAT_VERSION: u32 = 3;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct CatalogSeq(u64);

impl CatalogSeq {
    pub const ZERO: Self = Self(0);

    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0
    }

    pub fn next(self) -> Result<Self, CatalogError> {
        self.0
            .checked_add(1)
            .map(Self)
            .ok_or_else(|| CatalogError::Codec("catalog seq overflow".into()))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CatalogFence {
    pub owner: NodeId,
    pub epoch: CatalogEpoch,
}

impl CatalogFence {
    pub fn local() -> Self {
        Self {
            owner: NodeId::single_node(),
            epoch: CatalogEpoch::SINGLE_NODE,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum OffsetCursor {
    Pos(u64),
    Token(String),
}

impl OffsetCursor {
    pub fn as_pos(&self) -> Option<u64> {
        match self {
            Self::Pos(v) => Some(*v),
            Self::Token(_) => None,
        }
    }

    pub fn merge_watermark(&self, other: &Self) -> Self {
        match (self, other) {
            (Self::Pos(a), Self::Pos(b)) => Self::Pos((*a).max(*b)),
            (_, token @ Self::Token(_)) => token.clone(),
            (token @ Self::Token(_), Self::Pos(_)) => token.clone(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CommittedOffset {
    pub namespace: String,
    pub partition: String,
    pub filesize: u64,
    pub cursor: OffsetCursor,
    pub closed: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CommittedCheckpoint {
    pub logical_key: String,
    pub envelope: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum PayloadLocation {
    Disk { path: String },
    S3 { bucket: String, key: String },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SliceBitmap {
    slice_count: u32,
    bytes: Vec<u8>,
}

impl SliceBitmap {
    pub fn new(slice_count: u32) -> Self {
        let n = slice_count.div_ceil(8) as usize;
        Self {
            slice_count,
            bytes: vec![0; n],
        }
    }

    pub fn slice_count(&self) -> u32 {
        self.slice_count
    }

    pub fn or_bits(&mut self, ordinals: &[u32]) {
        for &ord in ordinals {
            if ord >= self.slice_count {
                continue;
            }
            let i = ord as usize;
            self.bytes[i / 8] |= 1 << (i % 8);
        }
    }

    pub fn is_done(&self, ordinal: u32) -> bool {
        if ordinal >= self.slice_count {
            return false;
        }
        let i = ordinal as usize;
        self.bytes[i / 8] & (1 << (i % 8)) != 0
    }

    pub fn all_done(&self) -> bool {
        if self.slice_count == 0 {
            return true;
        }
        for i in 0..self.slice_count as usize {
            if self.bytes[i / 8] & (1 << (i % 8)) == 0 {
                return false;
            }
        }
        true
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SliceDirEntry {
    pub ordinal: u32,
    pub namespace: String,
    pub partition: String,
    pub event_time: Option<i64>,
    pub start: u64,
    pub len: u64,
    pub codec: u8,
    pub row_count: Option<u64>,
    pub sink_ref: String,
    pub schema_fingerprint: String,
    pub cdc_meta_hash: Option<[u8; 32]>,
    /// Byte range of the CDC sidecar. Zero length means append (no sidecar).
    pub part_meta_start: u64,
    pub part_meta_len: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SegmentIndexRow {
    pub segment_id: SegmentId,
    pub version: u64,
    pub entries: Vec<SliceDirEntry>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SegmentRow {
    pub segment_id: SegmentId,
    pub seq: CatalogSeq,
    pub location: PayloadLocation,
    pub payload_len: u64,
    pub payload_sha256: [u8; 32],
    pub slice_count: u32,
    pub done: SliceBitmap,
    pub offsets: Vec<CommittedOffset>,
    pub checkpoints: Vec<CommittedCheckpoint>,
    pub epoch: CatalogEpoch,
    pub version: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum CompactionState {
    Pending,
    Sent,
    Acked,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CompactionRow {
    pub id: CompactionId,
    pub state: CompactionState,
    pub body: Vec<u8>,
    pub version: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ControlBody {
    Checkpoint {
        logical_key: String,
        envelope: Vec<u8>,
    },
    OffsetHint {
        position: u64,
        closed: bool,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ControlRow {
    pub seq: CatalogSeq,
    pub epoch: CatalogEpoch,
    pub body: ControlBody,
    pub version: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SeqRow {
    pub max_seq: CatalogSeq,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum FormatPhase {
    Imported,
    Clean,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FormatRow {
    pub version: u32,
    pub phase: FormatPhase,
    pub row_version: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum CatalogRow {
    Segment(SegmentRow),
    Index(SegmentIndexRow),
    /// Historical bincode discriminant 2. Never written. Decode is an error.
    Reserved2,
    Compaction(CompactionRow),
    Control(ControlRow),
    Seq(SeqRow),
    Format(FormatRow),
}

impl CatalogRow {
    pub fn encode(&self) -> Result<Vec<u8>, CatalogError> {
        if matches!(self, Self::Reserved2) {
            return Err(CatalogError::UnsupportedRow);
        }
        bincode::serialize(self).map_err(|err| CatalogError::Codec(err.to_string()))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CatalogError> {
        let row: Self =
            bincode::deserialize(bytes).map_err(|err| CatalogError::Codec(err.to_string()))?;
        if matches!(row, Self::Reserved2) {
            return Err(CatalogError::UnsupportedRow);
        }
        Ok(row)
    }

    pub fn sha256(bytes: &[u8]) -> [u8; 32] {
        Sha256::digest(bytes).into()
    }

    pub fn version(&self) -> Option<u64> {
        match self {
            Self::Segment(row) => Some(row.version),
            Self::Index(row) => Some(row.version),
            Self::Reserved2 => None,
            Self::Compaction(row) => Some(row.version),
            Self::Control(row) => Some(row.version),
            Self::Format(row) => Some(row.row_version),
            Self::Seq(_) => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PutCond {
    NotExists,
    SameSha,
    Version(u64),
    SeqAdvance,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeleteCond {
    Exists,
    Version(u64),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CatalogOp {
    Put {
        key: crate::key::CatalogKey,
        row: CatalogRow,
        cond: PutCond,
    },
    Delete {
        key: crate::key::CatalogKey,
        cond: DeleteCond,
    },
}

impl CatalogOp {
    pub fn encoded_len(&self) -> Result<usize, CatalogError> {
        match self {
            Self::Put { row, .. } => Ok(row.encode()?.len()),
            Self::Delete { .. } => Ok(0),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mfd_identity::SegmentId;

    #[test]
    fn slice_bitmap_or_is_idempotent_and_all_done() {
        let mut bits = SliceBitmap::new(3);
        assert!(!bits.all_done());
        bits.or_bits(&[0, 2]);
        bits.or_bits(&[0, 2]);
        assert!(!bits.all_done());
        bits.or_bits(&[1]);
        assert!(bits.all_done());
    }

    #[test]
    fn segment_row_roundtrips() {
        let row = CatalogRow::Segment(SegmentRow {
            segment_id: SegmentId::new("s").unwrap(),
            seq: CatalogSeq::new(1),
            location: PayloadLocation::Disk {
                path: "/tmp/s.seg".into(),
            },
            payload_len: 8,
            payload_sha256: [0; 32],
            slice_count: 1,
            done: SliceBitmap::new(1),
            offsets: vec![CommittedOffset {
                namespace: "ns".into(),
                partition: "p".into(),
                filesize: 0,
                cursor: OffsetCursor::Pos(1),
                closed: 1,
            }],
            checkpoints: vec![],
            epoch: CatalogEpoch::new(1),
            version: 0,
        });
        let bytes = row.encode().unwrap();
        assert_eq!(CatalogRow::decode(&bytes).unwrap(), row);
    }

    fn variant_index(row: &CatalogRow) -> u32 {
        u32::from_le_bytes(row.encode().unwrap()[..4].try_into().unwrap())
    }

    fn reserved2_bytes() -> Vec<u8> {
        bincode::serialize(&CatalogRow::Reserved2).unwrap()
    }

    #[test]
    fn catalog_row_variant_indexes_are_pinned() {
        let segment = CatalogRow::Segment(SegmentRow {
            segment_id: SegmentId::new("s").unwrap(),
            seq: CatalogSeq::new(1),
            location: PayloadLocation::Disk {
                path: "/tmp/s.seg".into(),
            },
            payload_len: 8,
            payload_sha256: [0; 32],
            slice_count: 1,
            done: SliceBitmap::new(1),
            offsets: vec![],
            checkpoints: vec![],
            epoch: CatalogEpoch::new(1),
            version: 0,
        });
        let index = CatalogRow::Index(SegmentIndexRow {
            segment_id: SegmentId::new("s").unwrap(),
            version: 0,
            entries: vec![],
        });
        let compaction = CatalogRow::Compaction(CompactionRow {
            id: crate::key::CompactionId::new("c").unwrap(),
            state: CompactionState::Pending,
            body: vec![1],
            version: 0,
        });
        let control = CatalogRow::Control(ControlRow {
            seq: CatalogSeq::new(1),
            epoch: CatalogEpoch::new(1),
            body: ControlBody::OffsetHint {
                position: 0,
                closed: false,
            },
            version: 0,
        });
        let seq = CatalogRow::Seq(SeqRow {
            max_seq: CatalogSeq::new(1),
        });
        let format = CatalogRow::Format(FormatRow {
            version: FORMAT_VERSION,
            phase: FormatPhase::Clean,
            row_version: 0,
        });
        assert_eq!(variant_index(&segment), 0);
        assert_eq!(variant_index(&index), 1);
        assert_eq!(&reserved2_bytes()[..4], &2u32.to_le_bytes());
        assert!(CatalogRow::decode(&reserved2_bytes()).is_err());
        assert_eq!(variant_index(&compaction), 3);
        assert_eq!(variant_index(&control), 4);
        assert_eq!(variant_index(&seq), 5);
        assert_eq!(&seq.encode().unwrap()[..4], &5u32.to_le_bytes());
        assert_eq!(variant_index(&format), 6);
    }

    #[test]
    fn segment_index_row_is_the_query_authority() {
        assert_eq!(FORMAT_VERSION, 3);
        let row = CatalogRow::Index(SegmentIndexRow {
            segment_id: SegmentId::new("s").unwrap(),
            version: 0,
            entries: vec![SliceDirEntry {
                ordinal: 0,
                namespace: "pipe".into(),
                partition: "p".into(),
                event_time: Some(1),
                start: 16,
                len: 32,
                codec: 0,
                row_count: None,
                sink_ref: "out".into(),
                schema_fingerprint: "fp".into(),
                cdc_meta_hash: None,
                part_meta_start: 8,
                part_meta_len: 0,
            }],
        });
        let bytes = row.encode().unwrap();
        assert_eq!(CatalogRow::decode(&bytes).unwrap(), row);
    }

    #[test]
    fn compaction_body_larger_than_the_old_4mib_ceiling_encodes() {
        let row = CatalogRow::Compaction(CompactionRow {
            id: CompactionId::new("c").unwrap(),
            state: CompactionState::Sent,
            body: vec![0; 4 * 1024 * 1024],
            version: 0,
        });
        let bytes = row
            .encode()
            .expect("fjall catalog rows have no byte ceiling");
        assert!(bytes.len() > 4 * 1024 * 1024);
        assert_eq!(CatalogRow::decode(&bytes).unwrap(), row);
    }

    #[test]
    fn catalog_row_has_no_byte_ceiling() {
        let src = include_str!("row.rs");
        assert!(!src.contains(concat!("ROW_MAX_", "BYTES")));
        assert!(!src.contains(concat!("RowToo", "Large")));
    }

    #[test]
    fn offset_cursor_merge_prefers_token_and_max_pos() {
        assert_eq!(
            OffsetCursor::Pos(3).merge_watermark(&OffsetCursor::Pos(9)),
            OffsetCursor::Pos(9)
        );
        assert_eq!(
            OffsetCursor::Pos(3).merge_watermark(&OffsetCursor::Token("seq".into())),
            OffsetCursor::Token("seq".into())
        );
        let bytes = bincode::serialize(&OffsetCursor::Token("abc".into())).unwrap();
        assert_eq!(
            bincode::deserialize::<OffsetCursor>(&bytes).unwrap(),
            OffsetCursor::Token("abc".into())
        );
    }
}
