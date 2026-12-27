use thiserror::Error;

#[derive(Clone, Debug, Eq, PartialEq, Error)]
pub enum CatalogError {
    #[error("catalog commit fenced")]
    Fenced,
    #[error("catalog condition failed")]
    ConditionFailed,
    #[error("catalog put version must be expected plus one")]
    VersionMustAdvance,
    #[error("unsupported catalog row")]
    UnsupportedRow,
    #[error("catalog transaction conflict")]
    Conflict,
    #[error("catalog codec: {0}")]
    Codec(String),
    #[error("catalog io: {0}")]
    Io(String),
    /// Fjall persist/commit failed; this Database handle will not accept writes.
    #[error("catalog poisoned")]
    Poisoned,
    #[error("SeqAdvance is only valid on CatalogKey::Seq")]
    SeqOpOnNonSeqKey,
    #[error("payload location does not match the configured layer")]
    WrongPayloadLayer,
}

impl From<CatalogError> for mfd_identity::DurableError {
    fn from(err: CatalogError) -> Self {
        match err {
            CatalogError::ConditionFailed | CatalogError::Conflict => {
                mfd_identity::DurableError::CatalogConflict
            }
            CatalogError::Fenced => mfd_identity::DurableError::Fenced,
            CatalogError::Poisoned => mfd_identity::DurableError::Poisoned,
            other => mfd_identity::DurableError::Io(other.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn catalog_error_has_no_dynamo_size_ceilings() {
        let src = include_str!("error.rs");
        assert!(!src.contains(concat!("Txn", "Full")));
        assert!(!src.contains(concat!("RowToo", "Large")));
        assert!(!src.contains(concat!("catalog transaction is ", "full")));
        assert!(!src.contains(concat!("catalog row exceeds size ", "ceiling")));
    }

    #[test]
    fn fjall_poison_is_durable_poison() {
        assert_eq!(
            mfd_identity::DurableError::from(super::CatalogError::Poisoned),
            mfd_identity::DurableError::Poisoned
        );
        assert_eq!(
            super::CatalogError::Poisoned.to_string(),
            "catalog poisoned"
        );
    }
}
