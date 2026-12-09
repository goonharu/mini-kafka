//! Broker registration against a real etcd (D12). Ignored by default; run with
//!
//! ```text
//! ETCD_ENDPOINTS=127.0.0.1:2379 cargo test -p mk-broker --test registry_etcd -- --ignored
//! ```
//!
//! Each test uses its own broker id (900000 + process id based), so tests can
//! run in parallel and next to a dev broker.

use std::time::Duration;

use etcd_client::{Client, PutOptions};
use mk_broker::BrokerError;
use mk_broker::registry::{RegistryConfig, broker_key, register};
use tokio::time::{Instant, sleep};

async fn etcd() -> Client {
    let endpoints =
        std::env::var("ETCD_ENDPOINTS").expect("set ETCD_ENDPOINTS, e.g. 127.0.0.1:2379");
    let endpoints: Vec<String> = endpoints.split(',').map(|s| s.trim().to_owned()).collect();
    Client::connect(endpoints, None).await.unwrap()
}

/// A broker id no other test (or run) uses at the same time.
fn test_id(n: i32) -> i32 {
    900_000 + (std::process::id() % 1000) as i32 * 10 + n
}

/// Short timings so tests run in seconds.
fn fast() -> RegistryConfig {
    RegistryConfig {
        ttl: Duration::from_secs(2),
        register_timeout: Duration::from_secs(6),
        retry_interval: Duration::from_millis(200),
    }
}

async fn value(client: &mut Client, key: &str) -> Option<(String, i64)> {
    let resp = client.get(key, None).await.unwrap();
    resp.kvs()
        .first()
        .map(|kv| (kv.value_str().unwrap().to_owned(), kv.lease()))
}

async fn cleanup(client: &mut Client, key: &str) {
    client.delete(key, None).await.unwrap();
}

#[tokio::test]
#[ignore = "needs etcd: set ETCD_ENDPOINTS"]
async fn registers_keeps_alive_and_revokes_on_shutdown() {
    let mut client = etcd().await;
    let id = test_id(0);
    let key = broker_key(id);
    cleanup(&mut client, &key).await;

    let reg = register(client.clone(), id, "broker1:9092", fast())
        .await
        .unwrap();
    assert_eq!(reg.key(), key);
    assert_eq!(
        value(&mut client, &key).await,
        Some(("broker1:9092".to_owned(), reg.lease_id()))
    );

    // Outlives two TTLs: keep-alive works.
    sleep(Duration::from_secs(5)).await;
    assert!(value(&mut client, &key).await.is_some());

    reg.shutdown().await.unwrap();
    assert_eq!(value(&mut client, &key).await, None, "key goes at once");
}

#[tokio::test]
#[ignore = "needs etcd: set ETCD_ENDPOINTS"]
async fn same_id_twice_fails_without_overwriting() {
    let mut client = etcd().await;
    let id = test_id(1);
    let key = broker_key(id);
    cleanup(&mut client, &key).await;

    let first = register(client.clone(), id, "a:9092", fast())
        .await
        .unwrap();
    let err = register(client.clone(), id, "b:9092", fast())
        .await
        .unwrap_err();
    assert!(
        matches!(err, BrokerError::AlreadyRegistered(i) if i == id),
        "{err}"
    );
    assert_eq!(value(&mut client, &key).await.unwrap().0, "a:9092");
    first.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "needs etcd: set ETCD_ENDPOINTS"]
async fn restart_waits_for_the_old_lease_to_expire() {
    let mut client = etcd().await;
    let id = test_id(2);
    let key = broker_key(id);
    cleanup(&mut client, &key).await;

    // A crashed broker: its key on a lease nobody keeps alive.
    let old = client.lease_grant(2, None).await.unwrap().id();
    client
        .put(
            key.as_str(),
            "old:9092",
            Some(PutOptions::new().with_lease(old)),
        )
        .await
        .unwrap();

    let start = Instant::now();
    let reg = register(client.clone(), id, "new:9092", fast())
        .await
        .unwrap();
    assert!(start.elapsed() >= Duration::from_millis(500), "had to wait");
    let (addr, lease) = value(&mut client, &key).await.unwrap();
    assert_eq!(addr, "new:9092");
    assert_ne!(lease, old);
    reg.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "needs etcd: set ETCD_ENDPOINTS"]
async fn re_registers_after_losing_the_lease() {
    let mut client = etcd().await;
    let id = test_id(3);
    let key = broker_key(id);
    cleanup(&mut client, &key).await;

    let reg = register(client.clone(), id, "broker3:9092", fast())
        .await
        .unwrap();
    let first = reg.lease_id();
    // Simulate a lease lost while the broker was cut off from etcd.
    client.lease_revoke(first).await.unwrap();
    assert_eq!(value(&mut client, &key).await, None);

    // Usually back within a second; the long deadline only matters on a slow
    // or loaded etcd (8 s flaked once), since the loop ends at the first hit.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some((addr, lease)) = value(&mut client, &key).await {
            assert_eq!(addr, "broker3:9092");
            assert_ne!(lease, first);
            assert_eq!(lease, reg.lease_id());
            break;
        }
        assert!(Instant::now() < deadline, "did not re-register");
        sleep(Duration::from_millis(200)).await;
    }
    reg.shutdown().await.unwrap();
    assert_eq!(value(&mut client, &key).await, None);
}
