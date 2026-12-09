//! Temporary error type for `group/`.
//!
//! Mirrors the `ClientError` variants requested in etcd-keys.md §8 (`Etcd`,
//! `NotOwner`, `RebalanceFailed`, `InvalidName`). It is replaced by the shared
//! `ClientError` once `error.rs` lands on `main` with #6; until then `group/`
//! cannot depend on it (AGENTS.md §5).

use std::error::Error;
use std::fmt;
use std::sync::Arc;

/// An error from the consumer group code.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum GroupError {
    /// An etcd request failed or the lease was lost. Retriable.
    Etcd(Arc<dyn Error + Send + Sync>),
    /// A topic, group or consumer id is outside the allowed charset (D9). Not retriable.
    InvalidName,
    /// Claims still failed after 10 rounds (etcd-keys.md §6 step 5); the member has
    /// left the group. Not retriable.
    RebalanceFailed,
    /// A guarded commit failed: at least one partition is no longer owned by this
    /// member (etcd-keys.md §7). Nothing was written. Not retriable; rebalance.
    NotOwner,
}

impl GroupError {
    /// An `Etcd` error carrying only a message, for failures etcd reports as a
    /// result rather than an error (e.g. a create-only transaction that lost).
    pub(crate) fn etcd_msg(msg: impl Into<String>) -> Self {
        let msg: String = msg.into();
        GroupError::Etcd(Arc::from(Box::<dyn Error + Send + Sync>::from(msg)))
    }
}

impl fmt::Display for GroupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            GroupError::Etcd(e) => write!(f, "etcd: {e}"),
            GroupError::InvalidName => f.write_str("invalid topic, group or consumer id"),
            GroupError::RebalanceFailed => {
                f.write_str("rebalance failed: partition claims kept conflicting")
            }
            GroupError::NotOwner => {
                f.write_str("commit rejected: a partition is no longer owned by this member")
            }
        }
    }
}

impl Error for GroupError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            GroupError::Etcd(e) => Some(e.as_ref()),
            GroupError::InvalidName | GroupError::RebalanceFailed | GroupError::NotOwner => None,
        }
    }
}

impl From<etcd_client::Error> for GroupError {
    fn from(e: etcd_client::Error) -> Self {
        GroupError::Etcd(Arc::new(e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn etcd_error_keeps_its_source_and_is_clone() {
        let e = GroupError::etcd_msg("boom");
        let copy = e.clone();
        assert_eq!(copy.to_string(), "etcd: boom");
        assert_eq!(copy.source().map(|s| s.to_string()), Some("boom".into()));
    }

    #[test]
    fn invalid_name_has_no_source() {
        assert!(GroupError::InvalidName.source().is_none());
    }

    #[test]
    fn not_owner_has_a_message_and_no_source() {
        let e = GroupError::NotOwner;
        assert!(e.to_string().contains("no longer owned"));
        assert!(e.source().is_none());
    }

    #[test]
    fn rebalance_failed_has_a_message_and_no_source() {
        let e = GroupError::RebalanceFailed;
        assert!(e.to_string().contains("rebalance failed"));
        assert!(e.source().is_none());
    }

    #[test]
    fn converts_from_etcd_client_error() {
        let e: GroupError = etcd_client::Error::InvalidArgs("bad".into()).into();
        assert!(matches!(e, GroupError::Etcd(_)));
    }
}
