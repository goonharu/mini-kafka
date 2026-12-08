//! Algorithm 1 step 1, the watch: every prefix a snapshot read, watched from the
//! next revision, so no change after the read is missed (D13, etcd-keys.md §6).

use etcd_client::{Client, WatchOptions, WatchStream};

use super::error::GroupError;
use super::keys::{members_prefix, partitions_prefix};
use super::snapshot::GroupSnapshot;

/// A watch on a snapshot's member and partition prefixes, from its revision + 1.
#[derive(Debug)]
pub struct GroupWatch {
    stream: WatchStream,
}

impl GroupWatch {
    /// Watches every prefix `snapshot` read (the group's members and each
    /// subscribed topic's partitions), starting at `snapshot.revision() + 1`.
    /// A change made between the read and this call is still reported.
    pub async fn after(client: &mut Client, snapshot: &GroupSnapshot) -> Result<Self, GroupError> {
        let mut prefixes = vec![members_prefix(snapshot.group())?];
        for t in snapshot.topics() {
            prefixes.push(partitions_prefix(t)?);
        }
        let options = WatchOptions::new()
            .with_prefix()
            .with_start_revision(snapshot.revision() + 1);

        let mut prefixes = prefixes.into_iter();
        let first = prefixes
            .next()
            .ok_or_else(|| GroupError::etcd_msg("nothing to watch"))?;
        // One stream carries every prefix, each as its own watch.
        let mut stream = client.watch(first, Some(options.clone())).await?;
        for p in prefixes {
            stream.watch(p, Some(options.clone())).await?;
        }
        Ok(GroupWatch { stream })
    }

    /// Waits until any watched key changes, which starts a rebalance (re-read the
    /// snapshot and watch again).
    ///
    /// Returns `Etcd` if the stream closes or etcd cancels a watch (e.g. the start
    /// revision was compacted); the caller then also re-reads.
    pub async fn changed(&mut self) -> Result<(), GroupError> {
        loop {
            let Some(resp) = self.stream.message().await? else {
                return Err(GroupError::etcd_msg("watch stream closed"));
            };
            if resp.canceled() {
                return Err(GroupError::etcd_msg(format!(
                    "watch canceled: {} (compact revision {})",
                    resp.cancel_reason(),
                    resp.compact_revision()
                )));
            }
            if !resp.events().is_empty() {
                return Ok(());
            }
        }
    }
}
