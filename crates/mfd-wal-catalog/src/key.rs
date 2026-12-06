use mfd_identity::{validate_path_component, PathError, SegmentId};

#[derive(
    Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, serde::Deserialize, serde::Serialize,
)]
pub struct CompactionId(String);

impl CompactionId {
    pub fn new(raw: impl Into<String>) -> Result<Self, PathError> {
        let value = raw.into();
        validate_path_component(&value)?;
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(
    Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, serde::Deserialize, serde::Serialize,
)]
pub struct CheckpointKey(String);

impl CheckpointKey {
    pub fn new(raw: impl Into<String>) -> Result<Self, PathError> {
        let value = raw.into();
        validate_path_component(&value)?;
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct OffsetHintKey {
    namespace: String,
    partition: String,
}

impl OffsetHintKey {
    pub fn new(
        namespace: impl Into<String>,
        partition: impl Into<String>,
    ) -> Result<Self, PathError> {
        let namespace = namespace.into();
        let partition = partition.into();
        validate_path_component(&namespace)?;
        validate_path_component(&partition)?;
        Ok(Self {
            namespace,
            partition,
        })
    }

    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    pub fn partition(&self) -> &str {
        &self.partition
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum CatalogPrefix {
    Segment,
    Index,
    Compaction,
    Checkpoint,
    OffsetHint,
}

impl CatalogPrefix {
    pub const ALL: [Self; 5] = [
        Self::Segment,
        Self::Index,
        Self::Compaction,
        Self::Checkpoint,
        Self::OffsetHint,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Segment => "wal#seg#",
            Self::Index => "wal#idx#",
            Self::Compaction => "wal#cmp#",
            Self::Checkpoint => "wal#cp#",
            Self::OffsetHint => "wal#hint#",
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum CatalogKey {
    Segment(SegmentId),
    Index(SegmentId),
    Compaction(CompactionId),
    Checkpoint(CheckpointKey),
    OffsetHint(OffsetHintKey),
    Seq,
    Format,
}

impl CatalogKey {
    pub fn encode(&self) -> String {
        match self {
            Self::Segment(id) => format!("wal#seg#{}", id.as_str()),
            Self::Index(id) => format!("wal#idx#{}", id.as_str()),
            Self::Compaction(id) => format!("wal#cmp#{}", id.as_str()),
            Self::Checkpoint(key) => format!("wal#cp#{}", key.as_str()),
            Self::OffsetHint(key) => {
                format!("wal#hint#{}#{}", key.namespace(), key.partition())
            }
            Self::Seq => "wal#seq".to_string(),
            Self::Format => "wal#format".to_string(),
        }
    }

    pub fn decode(sk: &str) -> Result<Self, PathError> {
        if sk == "wal#seq" {
            return Ok(Self::Seq);
        }
        if sk == "wal#format" {
            return Ok(Self::Format);
        }
        if let Some(rest) = sk.strip_prefix("wal#seg#") {
            return Ok(Self::Segment(SegmentId::new(rest)?));
        }
        if let Some(rest) = sk.strip_prefix("wal#idx#") {
            return Ok(Self::Index(SegmentId::new(rest)?));
        }
        if sk.starts_with("wal#slice#") {
            return Err(PathError::InvalidComponent(format!(
                "{sk} is not supported; delete or re-discover"
            )));
        }
        if let Some(rest) = sk.strip_prefix("wal#cmp#") {
            return Ok(Self::Compaction(CompactionId::new(rest)?));
        }
        if let Some(rest) = sk.strip_prefix("wal#cp#") {
            return Ok(Self::Checkpoint(CheckpointKey::new(rest)?));
        }
        if let Some(rest) = sk.strip_prefix("wal#hint#") {
            let (namespace, partition) = rest.split_once('#').ok_or_else(|| {
                PathError::InvalidComponent(format!(
                    "offset hint SK must be wal#hint#ns#part: {sk}"
                ))
            })?;
            return Ok(Self::OffsetHint(OffsetHintKey::new(namespace, partition)?));
        }
        Err(PathError::InvalidComponent(format!(
            "unknown catalog SK: {sk}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mfd_identity::SegmentId;

    #[test]
    fn codec_roundtrips_every_variant() {
        let keys = [
            CatalogKey::Segment(SegmentId::new("seg-1").unwrap()),
            CatalogKey::Index(SegmentId::new("seg-1").unwrap()),
            CatalogKey::Compaction(CompactionId::new("cmp-1").unwrap()),
            CatalogKey::Checkpoint(CheckpointKey::new("cp-1").unwrap()),
            CatalogKey::OffsetHint(OffsetHintKey::new("ns", "part").unwrap()),
            CatalogKey::Seq,
            CatalogKey::Format,
        ];
        for key in keys {
            let encoded = key.encode();
            assert_eq!(CatalogKey::decode(&encoded).unwrap(), key);
            assert!(
                !encoded.contains('?'),
                "SK must be produced only by CatalogKey::encode"
            );
        }
    }

    #[test]
    fn decode_rejects_unknown_and_hash_in_component() {
        assert!(CatalogKey::decode("wal#other").is_err());
        assert!(CatalogKey::decode("wal#seg#a#b").is_err());
        assert!(OffsetHintKey::new("ns#x", "p").is_err());
    }

    #[test]
    fn prefixes_are_stable() {
        assert_eq!(CatalogPrefix::Segment.as_str(), "wal#seg#");
        assert_eq!(CatalogPrefix::Index.as_str(), "wal#idx#");
        assert_eq!(CatalogPrefix::Compaction.as_str(), "wal#cmp#");
        assert_eq!(CatalogPrefix::Checkpoint.as_str(), "wal#cp#");
        assert_eq!(CatalogPrefix::OffsetHint.as_str(), "wal#hint#");
    }

    #[test]
    fn leftover_slice_key_fails_closed() {
        let err = CatalogKey::decode("wal#slice#live-seg#0").unwrap_err();
        assert!(err.to_string().contains("is not supported"), "{err}");
        assert!(err.to_string().contains("delete or re-discover"), "{err}");
    }

    #[test]
    fn index_key_is_segment_id() {
        let key = CatalogKey::Index(SegmentId::new("live-seg").unwrap());
        assert_eq!(key.encode(), "wal#idx#live-seg");
        assert_eq!(CatalogKey::decode("wal#idx#live-seg").unwrap(), key);
    }
}
