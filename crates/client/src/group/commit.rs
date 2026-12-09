//! Guarded offset commits: what one commit writes and which owner key guards it
//! (D13, etcd-keys.md §7).

use super::error::GroupError;
use super::keys::{offset_key, owner_key};

/// One partition's offset to commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionOffset {
    /// The topic.
    pub topic: String,
    /// The partition number.
    pub partition: i32,
    /// The next offset to read (D3): the last returned offset + 1. Must be >= 0.
    pub next_offset: i64,
}

/// One write of a guarded commit: put `value` at `offset_key` only if `owner_key`
/// is on the committing member's lease.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitEntry {
    /// The owner key whose lease is compared (`/mk/groups/<g>/owners/<t>/<p>`).
    pub owner_key: String,
    /// The offset key written (`/mk/groups/<g>/offsets/<t>/<p>`), with no lease.
    pub offset_key: String,
    /// The next offset to read, as decimal text.
    pub value: String,
}

/// Builds the entries of one guarded commit of `offsets` in `group`, in input order.
/// Returns `InvalidName` if the group or a topic name is invalid.
pub fn commit_entries(
    group: &str,
    offsets: &[PartitionOffset],
) -> Result<Vec<CommitEntry>, GroupError> {
    offsets
        .iter()
        .map(|o| {
            Ok(CommitEntry {
                owner_key: owner_key(group, &o.topic, o.partition)?,
                offset_key: offset_key(group, &o.topic, o.partition)?,
                value: o.next_offset.to_string(),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn offset(topic: &str, partition: i32, next_offset: i64) -> PartitionOffset {
        PartitionOffset {
            topic: topic.to_owned(),
            partition,
            next_offset,
        }
    }

    #[test]
    fn entries_pair_each_offset_key_with_its_owner_key() {
        let entries =
            commit_entries("stats", &[offset("chat", 10, 42), offset("logs", 0, 0)]).unwrap();
        assert_eq!(
            entries,
            vec![
                CommitEntry {
                    owner_key: "/mk/groups/stats/owners/chat/10".into(),
                    offset_key: "/mk/groups/stats/offsets/chat/10".into(),
                    value: "42".into(),
                },
                CommitEntry {
                    owner_key: "/mk/groups/stats/owners/logs/0".into(),
                    offset_key: "/mk/groups/stats/offsets/logs/0".into(),
                    value: "0".into(),
                },
            ]
        );
    }

    #[test]
    fn no_offsets_give_no_entries() {
        assert!(commit_entries("stats", &[]).unwrap().is_empty());
    }

    #[test]
    fn bad_names_are_rejected() {
        assert!(matches!(
            commit_entries("a/b", &[offset("chat", 0, 1)]),
            Err(GroupError::InvalidName)
        ));
        assert!(matches!(
            commit_entries("stats", &[offset("chat", 0, 1), offset("Chat", 1, 1)]),
            Err(GroupError::InvalidName)
        ));
    }
}
