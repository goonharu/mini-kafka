//! Group membership on an etcd lease (D13, etcd-keys.md §5).
//!
//! A member grants a lease, writes `/mk/groups/<group>/members/<consumer_id>`
//! create-only on that lease, keeps the lease alive every TTL/3 and revokes it on
//! `close`. If keep-alive fails, the `lost` signal fires; stopping fetches and
//! rejoining is left to the caller (Algorithm 1, a later step).

use std::fmt;
use std::time::Duration;

use etcd_client::{
    Client, Compare, CompareOp, LeaseKeepAliveStream, LeaseKeeper, PutOptions, Txn, TxnOp,
};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior};

use super::error::GroupError;
use super::keys::{consumer_id, member_key, member_value, validate_name};

/// Default member lease TTL (D13).
pub const SESSION_TTL: Duration = Duration::from_secs(10);

/// This process's membership in one consumer group.
///
/// Dropping it without `close` stops the keep-alive, so the member key goes when
/// the lease expires (within one TTL) instead of at once.
pub struct Membership {
    client: Client,
    consumer_id: String,
    lease_id: i64,
    lost: watch::Receiver<bool>,
    keep_alive: JoinHandle<()>,
}

// `etcd_client::Client` is not `Debug`, so it is left out.
impl fmt::Debug for Membership {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Membership")
            .field("consumer_id", &self.consumer_id)
            .field("lease_id", &self.lease_id)
            .field("lost", &self.is_lost())
            .finish_non_exhaustive()
    }
}

impl Membership {
    /// Joins `group` as a new member subscribed to `topics`.
    ///
    /// Generates the consumer id (`<client_id>-<random 64-bit hex>`), grants a lease
    /// of `ttl` (rounded down to whole seconds, at least 1 s), writes the member key
    /// only if it does not exist, and starts the keep-alive task.
    /// Returns `InvalidName` before contacting etcd if a name is invalid.
    pub async fn join<S: AsRef<str>>(
        mut client: Client,
        group: &str,
        client_id: &str,
        topics: &[S],
        ttl: Duration,
    ) -> Result<Self, GroupError> {
        validate_name(group)?;
        // Not an etcd failure, but GroupError has no better variant; map it to the
        // matching ClientError variant when ClientError replaces GroupError (#6).
        let suffix = getrandom::u64()
            .map_err(|e| GroupError::etcd_msg(format!("random consumer id: {e}")))?;
        let consumer_id = consumer_id(client_id, suffix)?;
        let key = member_key(group, &consumer_id)?;
        let value = member_value(topics)?;

        // Taken before the grant: the server's lease starts no earlier, so a local
        // deadline from here never outlives the real lease.
        let granted_at = Instant::now();
        let secs = i64::try_from(ttl.as_secs().max(1)).unwrap_or(i64::MAX);
        let grant = client.lease_grant(secs, None).await?;
        let lease_id = grant.id();

        match register(&mut client, &key, value, lease_id).await {
            Ok((keeper, stream)) => {
                let ttl = Duration::from_secs(grant.ttl().unsigned_abs());
                let (tx, lost) = watch::channel(false);
                let keep_alive = tokio::spawn(keep_alive(keeper, stream, granted_at, ttl, tx));
                Ok(Membership {
                    client,
                    consumer_id,
                    lease_id,
                    lost,
                    keep_alive,
                })
            }
            Err(e) => {
                // Best effort: the lease expires within one TTL anyway.
                let _ = client.lease_revoke(lease_id).await;
                Err(e)
            }
        }
    }

    /// This member's consumer id, unique per process.
    pub fn consumer_id(&self) -> &str {
        &self.consumer_id
    }

    /// The member lease. Owner keys (etcd-keys.md §6) go on the same lease.
    pub fn lease_id(&self) -> i64 {
        self.lease_id
    }

    /// True once keep-alive has failed: the lease, the member key and every owner
    /// key on the lease must be assumed gone (etcd-keys.md §5).
    pub fn is_lost(&self) -> bool {
        *self.lost.borrow()
    }

    /// A receiver that changes to `true` when the lease is lost.
    pub fn lost_signal(&self) -> watch::Receiver<bool> {
        self.lost.clone()
    }

    /// Leaves the group: stops keep-alive and revokes the lease, which deletes the
    /// member key and any owner keys at once. Does not commit (etcd-keys.md §8).
    pub async fn close(mut self) -> Result<(), GroupError> {
        self.keep_alive.abort();
        self.client.lease_revoke(self.lease_id).await?;
        Ok(())
    }
}

impl Drop for Membership {
    fn drop(&mut self) {
        self.keep_alive.abort();
    }
}

/// Writes the member key create-only on the lease, then opens the keep-alive stream.
async fn register(
    client: &mut Client,
    key: &str,
    value: String,
    lease_id: i64,
) -> Result<(LeaseKeeper, LeaseKeepAliveStream), GroupError> {
    let txn = Txn::new()
        .when([Compare::create_revision(key, CompareOp::Equal, 0)])
        .and_then([TxnOp::put(
            key,
            value,
            Some(PutOptions::new().with_lease(lease_id)),
        )]);
    if !client.txn(txn).await?.succeeded() {
        return Err(GroupError::etcd_msg(format!(
            "member key {key} already exists"
        )));
    }
    Ok(client.lease_keep_alive(lease_id).await?)
}

/// Renews the lease every TTL/3 until a renewal fails, etcd reports the lease
/// gone (TTL 0), or no answer arrives before the lease would have expired. Then
/// sets `lost`.
async fn keep_alive(
    mut keeper: LeaseKeeper,
    mut stream: LeaseKeepAliveStream,
    granted_at: Instant,
    ttl: Duration,
    lost: watch::Sender<bool>,
) {
    let period = ttl / 3;
    let mut expires = granted_at + ttl;
    let mut tick = tokio::time::interval_at(granted_at + period, period);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let sent = Instant::now();
        if keeper.keep_alive().await.is_err() {
            break;
        }
        match tokio::time::timeout_at(expires, stream.message()).await {
            Ok(Ok(Some(resp))) if resp.ttl() > 0 => {
                expires = sent + Duration::from_secs(resp.ttl().unsigned_abs());
            }
            _ => break,
        }
    }
    lost.send_replace(true);
}
