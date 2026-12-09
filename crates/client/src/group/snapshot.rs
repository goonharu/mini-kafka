//! Algorithm 1 step 1, the read: a group's members and its subscribed topics'
//! partitions at one etcd revision (D13, etcd-keys.md §6).

use std::collections::BTreeMap;

use etcd_client::{Client, GetOptions, GetResponse, Txn, TxnOp, TxnOpResponse};

use super::error::GroupError;
use super::keys::{
    members_prefix, parse_member, parse_partition_key, partitions_prefix, validate_topic,
};

/// A group's members and partitions as of one etcd revision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupSnapshot {
    group: String,
    topics: Vec<String>,
    revision: i64,
    members: BTreeMap<String, Vec<String>>,
    partitions: BTreeMap<String, Vec<i32>>,
}

impl GroupSnapshot {
    /// Reads `group`'s members and the partitions of each topic in `topics` in one
    /// etcd transaction, so both come from the same revision.
    ///
    /// Malformed keys (a bad consumer id, a non-numeric partition, non-UTF-8 bytes)
    /// are skipped with a warning. Every member reads the same keys, so every member
    /// skips the same ones.
    ///
    /// One read is one transaction with a get per prefix (the members plus one per
    /// topic), so it supports at most **127 subscribed topics**: etcd's default
    /// `--max-txn-ops` is 128, and etcd rejects a larger read.
    pub async fn read<S: AsRef<str>>(
        client: &mut Client,
        group: &str,
        topics: &[S],
    ) -> Result<Self, GroupError> {
        let mut snap = GroupSnapshot::empty(group, topics)?;
        let mut prefixes = vec![members_prefix(group)?];
        for t in &snap.topics {
            prefixes.push(partitions_prefix(t)?);
        }
        let ops: Vec<TxnOp> = prefixes
            .iter()
            .map(|p| TxnOp::get(p.as_str(), Some(GetOptions::new().with_prefix())))
            .collect();

        let resp = client.txn(Txn::new().and_then(ops)).await?;
        snap.revision = resp
            .header()
            .map(|h| h.revision())
            .ok_or_else(|| GroupError::etcd_msg("txn response has no header"))?;
        let gets: Vec<GetResponse> = resp
            .op_responses()
            .into_iter()
            .map(|r| match r {
                TxnOpResponse::Get(g) => Ok(g),
                _ => Err(GroupError::etcd_msg("txn returned a non-get response")),
            })
            .collect::<Result<_, _>>()?;
        if gets.len() != prefixes.len() {
            return Err(GroupError::etcd_msg(
                "txn returned the wrong number of responses",
            ));
        }

        let mut gets = gets.iter().map(text_pairs);
        snap.add_members(&prefixes[0], gets.next().unwrap_or_default());
        let topics = snap.topics.clone();
        for ((topic, prefix), kvs) in topics.iter().zip(&prefixes[1..]).zip(gets) {
            snap.add_partitions(topic, prefix, &kvs);
        }
        Ok(snap)
    }

    /// A snapshot with no members and no partitions, for `topics` validated,
    /// sorted and de-duplicated.
    fn empty<S: AsRef<str>>(group: &str, topics: &[S]) -> Result<Self, GroupError> {
        members_prefix(group)?;
        let mut names = Vec::with_capacity(topics.len());
        for t in topics {
            validate_topic(t.as_ref())?;
            names.push(t.as_ref().to_owned());
        }
        names.sort_unstable();
        names.dedup();
        Ok(GroupSnapshot {
            group: group.to_owned(),
            topics: names,
            revision: 0,
            members: BTreeMap::new(),
            partitions: BTreeMap::new(),
        })
    }

    /// A snapshot built in memory, for unit tests elsewhere in `group/`.
    /// `members` are `(consumer id, "topic1,topic2")`, `partitions` are
    /// `(topic, partition numbers)`.
    #[cfg(test)]
    pub(crate) fn for_tests(
        group: &str,
        topics: &[&str],
        members: &[(&str, &str)],
        partitions: &[(&str, &[i32])],
    ) -> Self {
        let mut s = GroupSnapshot::empty(group, topics).expect("valid test names");
        for (id, value) in members {
            let topics = value.split(',').map(str::to_owned).collect();
            s.members.insert((*id).to_owned(), topics);
        }
        for (topic, parts) in partitions {
            let mut parts = parts.to_vec();
            parts.sort_unstable();
            s.partitions.insert((*topic).to_owned(), parts);
        }
        s
    }

    fn add_members(&mut self, prefix: &str, kvs: Vec<(String, String)>) {
        for (k, v) in kvs {
            match parse_member(prefix, &k, &v) {
                Some((id, topics)) => {
                    self.members.insert(id, topics);
                }
                None => tracing::warn!(key = %k, "skipping malformed member key"),
            }
        }
    }

    fn add_partitions(&mut self, topic: &str, prefix: &str, kvs: &[(String, String)]) {
        let mut parts: Vec<i32> = kvs
            .iter()
            .filter_map(|(k, _)| {
                let p = parse_partition_key(prefix, k);
                if p.is_none() {
                    tracing::warn!(key = %k, "skipping malformed partition key");
                }
                p
            })
            .collect();
        parts.sort_unstable();
        parts.dedup();
        self.partitions.insert(topic.to_owned(), parts);
    }

    /// The group this snapshot was read for.
    pub fn group(&self) -> &str {
        &self.group
    }

    /// The subscribed topics, sorted and without duplicates.
    pub fn topics(&self) -> &[String] {
        &self.topics
    }

    /// The etcd revision R of the read. A watch starts at R + 1.
    pub fn revision(&self) -> i64 {
        self.revision
    }

    /// The members subscribed to `topic`, sorted by consumer id (C_T in
    /// etcd-keys.md §6 step 3).
    pub fn members_of(&self, topic: &str) -> Vec<&str> {
        self.members
            .iter()
            .filter(|(_, topics)| topics.iter().any(|t| t == topic))
            .map(|(id, _)| id.as_str())
            .collect()
    }

    /// `topic`'s partitions, sorted numerically (P_T in etcd-keys.md §6 step 3).
    /// Empty for a topic that does not exist or is not subscribed.
    pub fn partitions_of(&self, topic: &str) -> &[i32] {
        self.partitions.get(topic).map_or(&[], Vec::as_slice)
    }
}

/// The UTF-8 key/value pairs of a get response; other pairs are skipped with a
/// warning (every key and value this module writes is ASCII).
fn text_pairs(get: &GetResponse) -> Vec<(String, String)> {
    get.kvs()
        .iter()
        .filter_map(|kv| match (kv.key_str(), kv.value_str()) {
            (Ok(k), Ok(v)) => Some((k.to_owned(), v.to_owned())),
            _ => {
                let key = String::from_utf8_lossy(kv.key());
                tracing::warn!(key = %key, "skipping key or value that is not UTF-8");
                None
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::group::{consumer_id, member_key};

    fn pairs(kvs: &[(&str, &str)]) -> Vec<(String, String)> {
        kvs.iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    /// A snapshot of group "g" built the way `read` builds it.
    fn snapshot(
        topics: &[&str],
        members: &[(&str, &str)],
        parts: &[(&str, &[&str])],
    ) -> GroupSnapshot {
        let mut s = GroupSnapshot::empty("g", topics).unwrap();
        let entries: Vec<(String, String)> = members
            .iter()
            .map(|(id, v)| (member_key("g", id).unwrap(), (*v).to_owned()))
            .collect();
        s.add_members(&members_prefix("g").unwrap(), entries);
        for (topic, ps) in parts {
            let prefix = partitions_prefix(topic).unwrap();
            let kvs: Vec<(String, String)> = ps
                .iter()
                .map(|p| (format!("{prefix}{p}"), "1".to_owned()))
                .collect();
            s.add_partitions(topic, &prefix, &kvs);
        }
        s
    }

    #[test]
    fn partitions_come_back_in_numeric_order() {
        // etcd's byte order: "10" sorts between "1" and "2".
        let s = snapshot(&["chat"], &[], &[("chat", &["0", "1", "10", "2", "x"])]);
        assert_eq!(s.partitions_of("chat"), &[0, 1, 2, 10]);
        assert!(s.partitions_of("other").is_empty());
    }

    #[test]
    fn members_of_filters_by_topic_and_sorts_by_id() {
        let (a, b, c) = (
            consumer_id("a", 1).unwrap(),
            consumer_id("b", 2).unwrap(),
            consumer_id("c", 3).unwrap(),
        );
        let s = snapshot(
            &["chat", "logs"],
            &[(&c, "chat"), (&a, "chat,logs"), (&b, "logs")],
            &[],
        );
        assert_eq!(s.members_of("chat"), vec![a.as_str(), c.as_str()]);
        assert_eq!(s.members_of("logs"), vec![a.as_str(), b.as_str()]);
        assert!(s.members_of("none").is_empty());
    }

    #[test]
    fn malformed_member_keys_are_skipped() {
        let mut s = GroupSnapshot::empty("g", &["chat"]).unwrap();
        let prefix = members_prefix("g").unwrap();
        s.add_members(&prefix, pairs(&[(&format!("{prefix}no-id"), "chat")]));
        assert!(s.members_of("chat").is_empty());
    }

    #[test]
    fn topics_are_validated_sorted_and_deduplicated() {
        let s = GroupSnapshot::empty("g", &["logs", "chat", "logs"]).unwrap();
        assert_eq!(s.group(), "g");
        assert_eq!(s.topics(), &["chat".to_owned(), "logs".to_owned()]);
        assert_eq!(s.revision(), 0);
        assert!(matches!(
            GroupSnapshot::empty("g", &["Chat"]),
            Err(GroupError::InvalidName)
        ));
        assert!(matches!(
            GroupSnapshot::empty("a/b", &["chat"]),
            Err(GroupError::InvalidName)
        ));
    }
}
