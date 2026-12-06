//! Broker registration in etcd (D12, etcd-keys.md §3).
//!
//! ```text
//! /mk/brokers/<broker_id>  ->  advertised host:port   (on the broker's lease)
//! ```
//!
//! - **Register:** grant a lease (TTL 10 s), then write the key in a
//!   transaction that succeeds only if the key does not exist. If it exists
//!   (an old lease of a crashed broker with the same id, which expires within
//!   one TTL, or a live broker with the same id), retry until
//!   `register_timeout`, then give up.
//! - **Keep alive** every TTL/3 in a background task.
//! - **Keep-alive fails:** the broker keeps serving (D12), logs a warning
//!   and recovers in the background: first it tries to resume the same
//!   lease (a network blip shorter than the TTL leaves it alive); if etcd
//!   says the lease is gone, it registers again with a new lease.
//! - **Clean shutdown:** [`Registration::shutdown`] stops the task and
//!   revokes the lease, so the key goes at once.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use etcd_client::{Client, Compare, CompareOp, PutOptions, Txn, TxnOp};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, timeout};

use crate::error::{BrokerError, Result};

/// Prefix of every broker key; ends in `/` (etcd-keys.md §2).
pub const BROKERS_PREFIX: &str = "/mk/brokers/";

/// The etcd key of a broker: `/mk/brokers/<broker_id>` (decimal, not padded).
pub fn broker_key(broker_id: i32) -> String {
    format!("{BROKERS_PREFIX}{broker_id}")
}

/// Timings of registration. [`Default`] is the D12 setting; tests shorten it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RegistryConfig {
    /// Lease TTL (D12: 10 s). Whole seconds, at least 1.
    pub ttl: Duration,
    /// How long start-up keeps retrying while the key exists or etcd is
    /// unreachable. Default: two TTLs, enough for an old lease to expire.
    pub register_timeout: Duration,
    /// Pause between registration or recovery attempts.
    pub retry_interval: Duration,
}

impl Default for RegistryConfig {
    fn default() -> Self {
        RegistryConfig {
            ttl: Duration::from_secs(10),
            register_timeout: Duration::from_secs(20),
            retry_interval: Duration::from_secs(1),
        }
    }
}

impl RegistryConfig {
    fn ttl_secs(&self) -> i64 {
        i64::try_from(self.ttl.as_secs()).unwrap_or(i64::MAX).max(1)
    }

    fn keep_alive_interval(&self) -> Duration {
        Duration::from_secs(self.ttl_secs().unsigned_abs()) / 3
    }

    /// Upper bound for a single etcd call, so a hung call cannot outlive
    /// the lease unnoticed.
    fn call_timeout(&self) -> Duration {
        self.keep_alive_interval()
    }
}

/// A live registration. Dropping it without [`Registration::shutdown`]
/// stops keep-alive (the key then expires within one TTL) but does not
/// revoke the lease.
pub struct Registration {
    client: Client,
    key: String,
    lease: Arc<AtomicI64>,
    stop: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
    config: RegistryConfig,
}

impl std::fmt::Debug for Registration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Registration")
            .field("key", &self.key)
            .field("lease", &self.lease_id())
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl Registration {
    /// The lease the key is currently on. Changes after a re-registration.
    pub fn lease_id(&self) -> i64 {
        self.lease.load(Ordering::Acquire)
    }

    /// The registered key.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Stops keep-alive and revokes the lease, deleting the key at once.
    /// A revoke error is returned; the broker should still exit.
    pub async fn shutdown(mut self) -> Result<()> {
        let _ = self.stop.send(true);
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
        let lease = self.lease_id();
        match timeout(self.config.call_timeout(), self.client.lease_revoke(lease)).await {
            Ok(Ok(_)) => {
                tracing::info!(key = %self.key, lease, "lease revoked, broker unregistered");
                Ok(())
            }
            Ok(Err(e)) => Err(e.into()),
            Err(_) => Err(BrokerError::Timeout("lease revoke".into())),
        }
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

/// Registers `broker_id` → `advertised_addr` and starts keep-alive.
///
/// Retries while the key exists or etcd fails, for up to
/// `config.register_timeout`; then fails with `AlreadyRegistered` (key still
/// there) or the last etcd error.
pub async fn register(
    client: Client,
    broker_id: i32,
    advertised_addr: &str,
    config: RegistryConfig,
) -> Result<Registration> {
    let key = broker_key(broker_id);
    let deadline = Instant::now() + config.register_timeout;
    let mut attempt_client = client.clone();
    let lease = loop {
        let outcome = try_register(&mut attempt_client, &key, advertised_addr, &config).await;
        let last_error = match outcome {
            Ok(Some(lease)) => break lease,
            Ok(None) => {
                tracing::info!(%key, "key exists (old lease or same id elsewhere), retrying");
                BrokerError::AlreadyRegistered(broker_id)
            }
            Err(e) => {
                tracing::warn!(%key, "registration failed, retrying: {e}");
                e
            }
        };
        if Instant::now() + config.retry_interval > deadline {
            return Err(last_error);
        }
        sleep(config.retry_interval).await;
    };
    tracing::info!(%key, addr = advertised_addr, lease, "registered in etcd");

    let lease = Arc::new(AtomicI64::new(lease));
    let (stop, stop_rx) = watch::channel(false);
    let task = tokio::spawn(keep_alive_task(
        client.clone(),
        key.clone(),
        advertised_addr.to_owned(),
        Arc::clone(&lease),
        config,
        stop_rx,
    ));
    Ok(Registration {
        client,
        key,
        lease,
        stop,
        task: Some(task),
        config,
    })
}

/// One attempt: new lease, create-only put. `Ok(None)` if the key exists
/// (the new lease is then revoked).
async fn try_register(
    client: &mut Client,
    key: &str,
    value: &str,
    config: &RegistryConfig,
) -> Result<Option<i64>> {
    let limit = config.call_timeout();
    let lease = timeout(limit, client.lease_grant(config.ttl_secs(), None))
        .await
        .map_err(|_| BrokerError::Timeout("lease grant".into()))??
        .id();
    // create_revision == 0 means the key does not exist.
    let txn = Txn::new()
        .when([Compare::create_revision(key, CompareOp::Equal, 0)])
        .and_then([TxnOp::put(
            key,
            value,
            Some(PutOptions::new().with_lease(lease)),
        )]);
    let created = match timeout(limit, client.txn(txn)).await {
        Ok(Ok(resp)) => resp.succeeded(),
        Ok(Err(e)) => {
            let _ = timeout(limit, client.lease_revoke(lease)).await;
            return Err(e.into());
        }
        Err(_) => {
            let _ = timeout(limit, client.lease_revoke(lease)).await;
            return Err(BrokerError::Timeout("registration txn".into()));
        }
    };
    if created {
        Ok(Some(lease))
    } else {
        let _ = timeout(limit, client.lease_revoke(lease)).await;
        Ok(None)
    }
}

/// Why keep-alive on one lease ended.
enum KeepAliveEnd {
    Stopped,
    /// etcd answered that the lease no longer exists.
    Expired,
    /// etcd could not be reached or did not answer in time.
    Failed(String),
}

async fn keep_alive_task(
    mut client: Client,
    key: String,
    value: String,
    lease: Arc<AtomicI64>,
    config: RegistryConfig,
    mut stop: watch::Receiver<bool>,
) {
    loop {
        let current = lease.load(Ordering::Acquire);
        let mut expired = match keep_alive(&mut client, current, &config, &mut stop).await {
            KeepAliveEnd::Stopped => return,
            KeepAliveEnd::Expired => {
                tracing::warn!(%key, lease = current, "lease expired; still serving, re-registering");
                true
            }
            KeepAliveEnd::Failed(e) => {
                tracing::warn!(%key, lease = current, "keep-alive failed ({e}); still serving, recovering");
                false
            }
        };
        // Recover: resume the same lease while etcd may still hold it, or
        // register anew once it is gone.
        loop {
            if wait_or_stop(config.retry_interval, &mut stop).await {
                return;
            }
            if !expired {
                match keep_alive_once(&mut client, current, &config).await {
                    Ok(true) => {
                        tracing::info!(%key, lease = current, "keep-alive resumed on the same lease");
                        break;
                    }
                    Ok(false) => expired = true,
                    Err(e) => {
                        tracing::warn!(%key, "etcd still unreachable: {e}");
                        continue;
                    }
                }
            }
            match try_register(&mut client, &key, &value, &config).await {
                Ok(Some(new_lease)) => {
                    lease.store(new_lease, Ordering::Release);
                    tracing::info!(%key, lease = new_lease, "re-registered in etcd");
                    break;
                }
                Ok(None) => tracing::warn!(%key, "key exists under another lease, retrying"),
                Err(e) => tracing::warn!(%key, "re-registration failed, retrying: {e}"),
            }
        }
    }
}

/// Keeps `lease` alive every TTL/3 until stopped or a refresh fails.
async fn keep_alive(
    client: &mut Client,
    lease: i64,
    config: &RegistryConfig,
    stop: &mut watch::Receiver<bool>,
) -> KeepAliveEnd {
    let limit = config.call_timeout();
    let (mut keeper, mut stream) = match timeout(limit, client.lease_keep_alive(lease)).await {
        Ok(Ok(pair)) => pair,
        Ok(Err(e)) => return KeepAliveEnd::Failed(e.to_string()),
        Err(_) => return KeepAliveEnd::Failed("keep-alive open timed out".into()),
    };
    let mut tick = tokio::time::interval(config.keep_alive_interval());
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = stop.changed() => return KeepAliveEnd::Stopped,
        }
        if *stop.borrow() {
            return KeepAliveEnd::Stopped;
        }
        if let Err(e) = keeper.keep_alive().await {
            return KeepAliveEnd::Failed(e.to_string());
        }
        match timeout(limit, stream.message()).await {
            Ok(Ok(Some(resp))) if resp.ttl() > 0 => {}
            Ok(Ok(Some(_))) => return KeepAliveEnd::Expired,
            Ok(Ok(None)) => return KeepAliveEnd::Failed("keep-alive stream closed".into()),
            Ok(Err(e)) => return KeepAliveEnd::Failed(e.to_string()),
            Err(_) => return KeepAliveEnd::Failed("no keep-alive answer in time".into()),
        }
    }
}

/// One refresh on a fresh stream: `Ok(true)` if the lease is still alive,
/// `Ok(false)` if etcd says it has expired.
async fn keep_alive_once(client: &mut Client, lease: i64, config: &RegistryConfig) -> Result<bool> {
    let limit = config.call_timeout();
    let attempt = async {
        let (mut keeper, mut stream) = client.lease_keep_alive(lease).await?;
        keeper.keep_alive().await?;
        Ok::<_, etcd_client::Error>(stream.message().await?.is_some_and(|r| r.ttl() > 0))
    };
    match timeout(limit, attempt).await {
        Ok(result) => Ok(result?),
        Err(_) => Err(BrokerError::Timeout("keep-alive".into())),
    }
}

/// Sleeps `pause`; `true` if a stop was requested meanwhile.
async fn wait_or_stop(pause: Duration, stop: &mut watch::Receiver<bool>) -> bool {
    tokio::select! {
        _ = sleep(pause) => *stop.borrow(),
        _ = stop.changed() => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_layout() {
        assert_eq!(broker_key(0), "/mk/brokers/0");
        assert_eq!(broker_key(12), "/mk/brokers/12");
        assert!(BROKERS_PREFIX.ends_with('/'));
    }

    #[test]
    fn default_timings_match_d12() {
        let c = RegistryConfig::default();
        assert_eq!(c.ttl_secs(), 10);
        assert_eq!(c.keep_alive_interval(), Duration::from_secs(10) / 3);
        assert!(c.register_timeout > c.ttl);
    }

    #[test]
    fn ttl_is_at_least_one_second() {
        let c = RegistryConfig {
            ttl: Duration::from_millis(10),
            ..Default::default()
        };
        assert_eq!(c.ttl_secs(), 1);
        assert_eq!(c.keep_alive_interval(), Duration::from_secs(1) / 3);
    }
}
