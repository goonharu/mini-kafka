//! Algorithm 1 of the Kafka paper, steps 1–6 (D13, etcd-keys.md §6): read and
//! watch, release, compute, claim, back off on conflict, resume.

use std::time::Duration;

use etcd_client::{Client, Compare, CompareOp, GetOptions, PutOptions, Txn, TxnOp, TxnOpResponse};

use super::assign::assign_range;
use super::commit::{PartitionOffset, commit_entries};
use super::error::GroupError;
use super::keys::{offset_key, owner_key, owners_prefix};
use super::membership::Membership;
use super::snapshot::GroupSnapshot;
use super::watch::GroupWatch;

/// Failed claim rounds before a member gives up (etcd-keys.md §6 step 5).
const MAX_ROUNDS: u32 = 10;
/// Most gets in one offset-read transaction (etcd's default `--max-txn-ops`).
const MAX_TXN_OPS: usize = 128;

/// One partition this member owns after a rebalance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnedPartition {
    /// The topic.
    pub topic: String,
    /// The partition number.
    pub partition: i32,
    /// The committed offset, i.e. the next offset to read (D3), or `None` if
    /// nothing was committed yet; the fetch loop then applies the reset policy (D14).
    pub committed: Option<i64>,
}

/// The result of a successful rebalance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assignment {
    /// The etcd revision R the assignment was computed from.
    pub revision: i64,
    /// The owned partitions, sorted by topic, then partition number.
    pub partitions: Vec<OwnedPartition>,
}

/// A member of one consumer group that takes part in rebalances.
pub struct GroupMember {
    client: Client,
    group: String,
    topics: Vec<String>,
    /// `None` once the member gave up after `MAX_ROUNDS` (it has left the group).
    membership: Option<Membership>,
}

// `etcd_client::Client` is not `Debug`, so it is left out.
impl std::fmt::Debug for GroupMember {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GroupMember")
            .field("group", &self.group)
            .field("topics", &self.topics)
            .field("membership", &self.membership)
            .finish_non_exhaustive()
    }
}

impl GroupMember {
    /// Joins `group` (see [`Membership::join`]) subscribed to `topics`.
    pub async fn join<S: AsRef<str>>(
        client: Client,
        group: &str,
        client_id: &str,
        topics: &[S],
        ttl: Duration,
    ) -> Result<Self, GroupError> {
        let membership = Membership::join(client.clone(), group, client_id, topics, ttl).await?;
        Ok(GroupMember {
            client,
            group: group.to_owned(),
            topics: topics.iter().map(|t| t.as_ref().to_owned()).collect(),
            membership: Some(membership),
        })
    }

    /// The membership, or `None` after a failed rebalance closed it.
    pub fn membership(&self) -> Option<&Membership> {
        self.membership.as_ref()
    }

    /// Runs Algorithm 1 once and returns the owned partitions with their committed
    /// offsets, plus a watch from the read revision + 1. When the watch reports a
    /// change, the caller stops fetching and calls `rebalance` again. Every claim
    /// round re-reads the group, so a member that read before another joined picks
    /// up the new member set on its next round; the returned watch belongs to the
    /// read the assignment was computed from.
    ///
    /// Errors: `Etcd` if etcd fails or the lease is already lost (rejoin is a later
    /// step); `RebalanceFailed` if claims still conflict after 10 rounds, in which
    /// case the member has already left the group (lease revoked), and on every
    /// call after that.
    pub async fn rebalance(&mut self) -> Result<(Assignment, GroupWatch), GroupError> {
        let (me, lease) = match &self.membership {
            None => return Err(GroupError::RebalanceFailed),
            Some(m) if m.is_lost() => return Err(GroupError::etcd_msg("member lease lost")),
            Some(m) => (m.consumer_id().to_owned(), m.lease_id()),
        };

        for round in 1..=MAX_ROUNDS {
            // Step 1, every round: a member with a stale view must re-read, or a peer
            // with the newer view keeps the partitions it claims for all 10 rounds.
            // Read at revision R, watch from R + 1; the last round's watch is dropped.
            let snapshot = GroupSnapshot::read(&mut self.client, &self.group, &self.topics).await?;
            let watch = GroupWatch::after(&mut self.client, &snapshot).await?;
            // Step 3: compute from the revision-R read.
            let targets = targets(&snapshot, &me);
            // Step 2: release (no commit).
            self.release(lease).await?;
            // Step 4: claim.
            if self.claim_all(&targets, &me, lease).await? {
                // Step 6: resume from the committed offsets.
                let partitions = self.read_committed(&targets).await?;
                return Ok((
                    Assignment {
                        revision: snapshot.revision(),
                        partitions,
                    },
                    watch,
                ));
            }
            // Step 5: conflict. Release what was claimed, back off, retry from step 1.
            self.release(lease).await?;
            if round < MAX_ROUNDS {
                tokio::time::sleep(backoff(random_u64()?)).await;
            }
        }

        // Close first, so the others stop leaving this member's range to it.
        if let Some(m) = self.membership.take() {
            m.close().await?;
        }
        Err(GroupError::RebalanceFailed)
    }

    /// Commits `offsets` (next offset to read per partition) in one guarded etcd
    /// transaction (D13, etcd-keys.md §7): every owner key must be on this member's
    /// lease, else nothing is written and `NotOwner` is returned; the caller then
    /// rebalances. A missing owner key also fails its compare.
    ///
    /// One entry per partition, at most 128 per call (etcd's default
    /// `--max-txn-ops`); etcd rejects more, or a partition given twice, as `Etcd`.
    /// Returns `NotOwner` after a failed rebalance closed the membership, and `Ok`
    /// without contacting etcd for an empty list.
    pub async fn commit(&mut self, offsets: &[PartitionOffset]) -> Result<(), GroupError> {
        let Some(m) = &self.membership else {
            return Err(GroupError::NotOwner);
        };
        let lease = m.lease_id();
        let entries = commit_entries(&self.group, offsets)?;
        if entries.is_empty() {
            return Ok(());
        }
        let compares: Vec<Compare> = entries
            .iter()
            .map(|e| Compare::lease(e.owner_key.as_str(), CompareOp::Equal, lease))
            .collect();
        let puts: Vec<TxnOp> = entries
            .iter()
            .map(|e| TxnOp::put(e.offset_key.as_str(), e.value.as_str(), None))
            .collect();
        let resp = self
            .client
            .txn(Txn::new().when(compares).and_then(puts))
            .await?;
        if resp.succeeded() {
            Ok(())
        } else {
            Err(GroupError::NotOwner)
        }
    }

    /// Leaves the group: revokes the lease, which deletes the member key and every
    /// owner key at once. Does not commit.
    pub async fn close(mut self) -> Result<(), GroupError> {
        match self.membership.take() {
            Some(m) => m.close().await,
            None => Ok(()),
        }
    }

    /// Deletes every owner key in the group that is on this member's lease. Each
    /// delete compares the lease, so a key that already has a new owner stays.
    async fn release(&mut self, lease: i64) -> Result<(), GroupError> {
        let prefix = owners_prefix(&self.group)?;
        let resp = self
            .client
            .get(
                prefix,
                Some(GetOptions::new().with_prefix().with_keys_only()),
            )
            .await?;
        for kv in resp.kvs().iter().filter(|kv| kv.lease() == lease) {
            let key = kv.key().to_vec();
            let txn = Txn::new()
                .when([Compare::lease(key.clone(), CompareOp::Equal, lease)])
                .and_then([TxnOp::delete(key, None)]);
            self.client.txn(txn).await?;
        }
        Ok(())
    }

    /// Claims each target with a create-only write on the member's lease. Stops at
    /// the first conflict and returns `false`.
    async fn claim_all(
        &mut self,
        targets: &[(String, i32)],
        me: &str,
        lease: i64,
    ) -> Result<bool, GroupError> {
        for (topic, p) in targets {
            let key = owner_key(&self.group, topic, *p)?;
            let txn = Txn::new()
                .when([Compare::create_revision(key.as_str(), CompareOp::Equal, 0)])
                .and_then([TxnOp::put(
                    key.as_str(),
                    me,
                    Some(PutOptions::new().with_lease(lease)),
                )]);
            if !self.client.txn(txn).await?.succeeded() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Reads the committed offset of each target, at most 128 per transaction.
    async fn read_committed(
        &mut self,
        targets: &[(String, i32)],
    ) -> Result<Vec<OwnedPartition>, GroupError> {
        let mut owned = Vec::with_capacity(targets.len());
        for chunk in targets.chunks(MAX_TXN_OPS) {
            let mut ops = Vec::with_capacity(chunk.len());
            for (topic, p) in chunk {
                ops.push(TxnOp::get(offset_key(&self.group, topic, *p)?, None));
            }
            let resp = self.client.txn(Txn::new().and_then(ops)).await?;
            let gets = resp.op_responses();
            if gets.len() != chunk.len() {
                return Err(GroupError::etcd_msg(
                    "txn returned the wrong number of responses",
                ));
            }
            for ((topic, p), get) in chunk.iter().zip(gets) {
                let TxnOpResponse::Get(get) = get else {
                    return Err(GroupError::etcd_msg("txn returned a non-get response"));
                };
                let committed = get.kvs().first().and_then(|kv| {
                    let parsed = kv.value_str().ok().and_then(parse_offset);
                    if parsed.is_none() {
                        tracing::warn!(topic = %topic, partition = p, "ignoring malformed committed offset");
                    }
                    parsed
                });
                owned.push(OwnedPartition {
                    topic: topic.clone(),
                    partition: *p,
                    committed,
                });
            }
        }
        Ok(owned)
    }
}

/// The partitions `me` should own: per subscribed topic, its range of the topic's
/// partitions among the members subscribed to it (etcd-keys.md §6 step 3). Sorted
/// by topic, then partition.
fn targets(snapshot: &GroupSnapshot, me: &str) -> Vec<(String, i32)> {
    let mut out = Vec::new();
    for topic in snapshot.topics() {
        let members = snapshot.members_of(topic);
        for p in assign_range(snapshot.partitions_of(topic), &members, me) {
            out.push((topic.clone(), p));
        }
    }
    out
}

/// The wait after a conflict round: 100 to 500 ms, picked by `random`.
fn backoff(random: u64) -> Duration {
    Duration::from_millis(100 + random % 401)
}

fn random_u64() -> Result<u64, GroupError> {
    // Not an etcd failure; mapped like Membership::join's (see track-2.md).
    getrandom::u64().map_err(|e| GroupError::etcd_msg(format!("random back-off: {e}")))
}

/// Parses a committed offset: a decimal `i64` >= 0.
fn parse_offset(value: &str) -> Option<i64> {
    value.parse().ok().filter(|o| *o >= 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn owned(t: &[(String, i32)]) -> Vec<(&str, i32)> {
        t.iter().map(|(topic, p)| (topic.as_str(), *p)).collect()
    }

    #[test]
    fn targets_take_this_members_range_of_each_topic() {
        let snap = GroupSnapshot::for_tests(
            "g",
            &["chat", "logs"],
            &[("a-1", "chat,logs"), ("b-2", "chat"), ("c-3", "logs")],
            &[("chat", &[0, 1, 2, 10, 4]), ("logs", &[0, 1])],
        );
        assert_eq!(
            owned(&targets(&snap, "a-1")),
            vec![("chat", 0), ("chat", 1), ("chat", 2), ("logs", 0)]
        );
        assert_eq!(
            owned(&targets(&snap, "b-2")),
            vec![("chat", 4), ("chat", 10)]
        );
        assert_eq!(owned(&targets(&snap, "c-3")), vec![("logs", 1)]);
    }

    #[test]
    fn targets_are_empty_for_a_non_member_or_no_partitions() {
        let snap = GroupSnapshot::for_tests("g", &["chat"], &[("a-1", "chat")], &[]);
        assert!(targets(&snap, "a-1").is_empty());
        let snap = GroupSnapshot::for_tests("g", &["chat"], &[("a-1", "chat")], &[("chat", &[0])]);
        assert!(targets(&snap, "z-9").is_empty());
    }

    #[test]
    fn backoff_stays_between_100_and_500_ms() {
        assert_eq!(backoff(0), Duration::from_millis(100));
        assert_eq!(backoff(400), Duration::from_millis(500));
        assert_eq!(backoff(401), Duration::from_millis(100));
        for r in [1, 7, 12345, u64::MAX, u64::MAX - 1] {
            let ms = backoff(r).as_millis();
            assert!((100..=500).contains(&ms), "{r}: {ms}");
        }
    }

    #[test]
    fn random_u64_works() {
        assert!(random_u64().is_ok());
    }

    #[test]
    fn offsets_parse_as_non_negative_decimals() {
        assert_eq!(parse_offset("0"), Some(0));
        assert_eq!(parse_offset("42"), Some(42));
        for bad in ["", "-1", "x", "4.2", " 1"] {
            assert_eq!(parse_offset(bad), None, "{bad:?}");
        }
    }
}
