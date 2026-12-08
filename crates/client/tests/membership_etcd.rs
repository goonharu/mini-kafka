//! Membership against a real etcd (D13, etcd-keys.md §5).
//!
//! Ignored by default. Run with a local etcd:
//! `ETCD_ENDPOINTS=127.0.0.1:2379 cargo test -p mk-client --features group --test membership_etcd -- --ignored`
#![cfg(feature = "group")]

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use etcd_client::Client;
use mk_client::group::{GroupError, Membership, member_key};

const SHORT_TTL: Duration = Duration::from_secs(3);

async fn client() -> Client {
    let endpoints =
        std::env::var("ETCD_ENDPOINTS").expect("set ETCD_ENDPOINTS, e.g. 127.0.0.1:2379");
    let endpoints: Vec<&str> = endpoints.split(',').collect();
    Client::connect(endpoints, None)
        .await
        .expect("connect to etcd")
}

/// A group name no other test run uses.
fn fresh_group(tag: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("test-{tag}-{}-{nanos}", std::process::id())
}

/// The member key's value and lease, or `None` if the key is absent.
async fn read_member(c: &mut Client, group: &str, m: &Membership) -> Option<(String, i64)> {
    let key = member_key(group, m.consumer_id()).unwrap();
    let resp = c.get(key, None).await.unwrap();
    resp.kvs()
        .first()
        .map(|kv| (kv.value_str().unwrap().to_owned(), kv.lease()))
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn join_writes_member_key_on_its_lease() {
    let mut c = client().await;
    let group = fresh_group("join");
    let m = Membership::join(c.clone(), &group, "stats", &["chat", "logs"], SHORT_TTL)
        .await
        .unwrap();

    let (prefix, hex) = m.consumer_id().rsplit_once('-').unwrap();
    assert_eq!(prefix, "stats");
    assert_eq!(hex.len(), 16);
    assert_eq!(
        read_member(&mut c, &group, &m).await,
        Some(("chat,logs".to_owned(), m.lease_id()))
    );
    assert!(!m.is_lost());
    m.close().await.unwrap();
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn close_deletes_member_key_at_once() {
    let mut c = client().await;
    let group = fresh_group("close");
    let m = Membership::join(c.clone(), &group, "stats", &["chat"], SHORT_TTL)
        .await
        .unwrap();
    let key = member_key(&group, m.consumer_id()).unwrap();
    m.close().await.unwrap();

    assert!(c.get(key, None).await.unwrap().kvs().is_empty());
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn keep_alive_holds_key_past_ttl() {
    let mut c = client().await;
    let group = fresh_group("alive");
    let m = Membership::join(c.clone(), &group, "stats", &["chat"], SHORT_TTL)
        .await
        .unwrap();

    tokio::time::sleep(SHORT_TTL * 2).await;
    assert!(read_member(&mut c, &group, &m).await.is_some());
    assert!(!m.is_lost());
    m.close().await.unwrap();
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn drop_without_close_lets_key_expire() {
    let mut c = client().await;
    let group = fresh_group("drop");
    let m = Membership::join(c.clone(), &group, "stats", &["chat"], SHORT_TTL)
        .await
        .unwrap();
    let key = member_key(&group, m.consumer_id()).unwrap();
    drop(m);

    // TTL plus slack for etcd's expiry check.
    tokio::time::sleep(SHORT_TTL + Duration::from_secs(3)).await;
    assert!(c.get(key, None).await.unwrap().kvs().is_empty());
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn revoked_lease_sets_lost() {
    let mut c = client().await;
    let group = fresh_group("lost");
    let m = Membership::join(c.clone(), &group, "stats", &["chat"], SHORT_TTL)
        .await
        .unwrap();
    let mut lost = m.lost_signal();

    c.lease_revoke(m.lease_id()).await.unwrap();
    tokio::time::timeout(SHORT_TTL * 2, lost.wait_for(|l| *l))
        .await
        .expect("lost within two TTLs")
        .unwrap();
    assert!(m.is_lost());
    assert!(read_member(&mut c, &group, &m).await.is_none());
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn two_members_get_distinct_keys() {
    let mut c = client().await;
    let group = fresh_group("two");
    let a = Membership::join(c.clone(), &group, "stats", &["chat"], SHORT_TTL)
        .await
        .unwrap();
    let b = Membership::join(c.clone(), &group, "stats", &["chat"], SHORT_TTL)
        .await
        .unwrap();

    assert_ne!(a.consumer_id(), b.consumer_id());
    assert_ne!(a.lease_id(), b.lease_id());
    assert!(read_member(&mut c, &group, &a).await.is_some());
    assert!(read_member(&mut c, &group, &b).await.is_some());
    a.close().await.unwrap();
    b.close().await.unwrap();
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn invalid_names_are_rejected() {
    let c = client().await;
    for (group, client_id, topic) in [
        ("a/b", "stats", "chat"),
        ("g", "", "chat"),
        ("g", "stats", "Chat"),
    ] {
        let r = Membership::join(c.clone(), group, client_id, &[topic], SHORT_TTL).await;
        assert!(
            matches!(r, Err(GroupError::InvalidName)),
            "{group} {client_id} {topic}"
        );
    }
}
