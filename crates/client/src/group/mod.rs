//! Consumer groups through etcd (D10, D13): membership on leases, partition
//! ownership (Algorithm 1 of the Kafka paper) and guarded offset commits.
//!
//! Built only with the `group` Cargo feature (D7), so producer-only tools do not
//! depend on `etcd-client`. Key layout: `docs/contracts/etcd-keys.md`.

mod assign;
mod commit;
mod error;
mod keys;
mod membership;
mod rebalance;
mod snapshot;
mod watch;

pub use assign::assign_range;
pub use commit::{CommitEntry, PartitionOffset, commit_entries};
pub use error::GroupError;
pub use keys::{
    consumer_id, member_key, member_value, members_prefix, offset_key, owner_key, owners_prefix,
    parse_member, parse_partition_key, partitions_prefix, validate_name, validate_topic,
};
pub use membership::{Membership, SESSION_TTL};
pub use rebalance::{Assignment, GroupMember, OwnedPartition};
pub use snapshot::GroupSnapshot;
pub use watch::GroupWatch;
