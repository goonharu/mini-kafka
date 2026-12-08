//! Algorithm 1 (release, claim, back-off, resume) against a real etcd
//! (D13, etcd-keys.md §6).
//!
//! Ignored by default. Run with a local etcd:
//! `ETCD_ENDPOINTS=127.0.0.1:2379 cargo test -p mk-client --features group --test rebalance_etcd -- --ignored`
#![cfg(feature = "group")]

mod common;

use std::time::Duration;

use common::{client, delete_topic, fresh_name, put_partitions};
use etcd_client::{Client, DeleteOptions, GetOptions, PutOptions};
use mk_client::group::{
    Assignment, GroupError, GroupMember, members_prefix, offset_key, owner_key,
};

const TTL: Duration = Duration::from_secs(5);

/// `(partition, committed)` pairs of an assignment, for one-topic tests.
fn parts(a: &Assignment) -> Vec<(i32, Option<i64>)> {
    a.partitions
        .iter()
        .map(|o| (o.partition, o.committed))
        .collect()
}

/// Deletes every key of `group` (offsets have no lease).
async fn delete_group(c: &mut Client, group: &str) {
    let prefix = format!("/mk/groups/{group}/");
    c.delete(prefix, Some(DeleteOptions::new().with_prefix()))
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn single_member_claims_every_partition_on_its_lease() {
    let mut c = client().await;
    let (group, topic) = (fresh_name("g"), fresh_name("t"));
    put_partitions(&mut c, &topic, &[0, 1, 2, 10]).await;
    let mut a = GroupMember::join(c.clone(), &group, "a", &[topic.as_str()], TTL)
        .await
        .unwrap();

    let (assignment, _watch) = a.rebalance().await.unwrap();

    assert_eq!(
        parts(&assignment),
        vec![(0, None), (1, None), (2, None), (10, None)]
    );
    let m = a.membership().unwrap();
    for p in [0, 1, 2, 10] {
        let resp = c
            .get(owner_key(&group, &topic, p).unwrap(), None)
            .await
            .unwrap();
        let kv = &resp.kvs()[0];
        assert_eq!(kv.value_str().unwrap(), m.consumer_id());
        assert_eq!(kv.lease(), m.lease_id());
    }
    a.close().await.unwrap();
    delete_topic(&mut c, &topic).await;
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn two_members_split_the_partitions_by_range() {
    let mut c = client().await;
    let (group, topic) = (fresh_name("g"), fresh_name("t"));
    put_partitions(&mut c, &topic, &[0, 1, 2, 3, 4]).await;
    let mut a = GroupMember::join(c.clone(), &group, "a", &[topic.as_str()], TTL)
        .await
        .unwrap();
    let mut b = GroupMember::join(c.clone(), &group, "b", &[topic.as_str()], TTL)
        .await
        .unwrap();

    let (ra, rb) = tokio::join!(a.rebalance(), b.rebalance());
    let (aa, _wa) = ra.unwrap();
    let (ab, _wb) = rb.unwrap();

    // The member with the smaller consumer id takes the first range (3 of 5).
    let a_first = a.membership().unwrap().consumer_id() < b.membership().unwrap().consumer_id();
    let (first, second) = if a_first { (&aa, &ab) } else { (&ab, &aa) };
    assert_eq!(parts(first), vec![(0, None), (1, None), (2, None)]);
    assert_eq!(parts(second), vec![(3, None), (4, None)]);

    a.close().await.unwrap();
    b.close().await.unwrap();
    delete_topic(&mut c, &topic).await;
}

/// Arthur's #16 repro: A reads the group as {A} and starts claiming all 128
/// partitions; B joins 5 ms later, reads {A, B} and claims its half. A must re-read
/// on its next round instead of conflicting on B's half for all 10 rounds.
#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn member_with_a_stale_view_rereads_and_takes_its_half() {
    let mut c = client().await;
    let (group, topic) = (fresh_name("g"), fresh_name("t"));
    let all: Vec<i32> = (0..128).collect();
    put_partitions(&mut c, &topic, &all).await;
    let mut a = GroupMember::join(c.clone(), &group, "a", &[topic.as_str()], TTL)
        .await
        .unwrap();
    let cb = c.clone();
    let late_b = async {
        tokio::time::sleep(Duration::from_millis(5)).await;
        let mut b = GroupMember::join(cb, &group, "b", &[topic.as_str()], TTL)
            .await
            .unwrap();
        let r = b.rebalance().await;
        (b, r)
    };

    let (ra, (b, rb)) = tokio::join!(a.rebalance(), late_b);
    let (aa, _wa) = ra.expect("A re-reads instead of giving up");
    let (ab, _wb) = rb.unwrap();

    assert_eq!(aa.partitions.len(), 64, "A: {:?}", parts(&aa));
    assert_eq!(ab.partitions.len(), 64, "B: {:?}", parts(&ab));
    let mut union: Vec<i32> = aa
        .partitions
        .iter()
        .chain(&ab.partitions)
        .map(|o| o.partition)
        .collect();
    union.sort_unstable();
    assert_eq!(union, all);

    a.close().await.unwrap();
    b.close().await.unwrap();
    delete_topic(&mut c, &topic).await;
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn survivor_takes_over_after_a_member_leaves() {
    let mut c = client().await;
    let (group, topic) = (fresh_name("g"), fresh_name("t"));
    put_partitions(&mut c, &topic, &[0, 1, 2, 3]).await;
    let mut a = GroupMember::join(c.clone(), &group, "a", &[topic.as_str()], TTL)
        .await
        .unwrap();
    let mut b = GroupMember::join(c.clone(), &group, "b", &[topic.as_str()], TTL)
        .await
        .unwrap();
    let (ra, rb) = tokio::join!(a.rebalance(), b.rebalance());
    let (_, mut watch) = ra.unwrap();
    rb.unwrap();

    b.close().await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), watch.changed())
        .await
        .expect("watch reports the leave")
        .unwrap();
    let (assignment, _watch) = a.rebalance().await.unwrap();

    assert_eq!(
        parts(&assignment),
        vec![(0, None), (1, None), (2, None), (3, None)]
    );
    a.close().await.unwrap();
    delete_topic(&mut c, &topic).await;
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn conflict_is_retried_until_the_old_owner_lets_go() {
    let mut c = client().await;
    let (group, topic) = (fresh_name("g"), fresh_name("t"));
    put_partitions(&mut c, &topic, &[0, 1]).await;
    // A stale owner of partition 1 on its own lease, revoked after 600 ms.
    let stale = c.lease_grant(10, None).await.unwrap().id();
    let key = owner_key(&group, &topic, 1).unwrap();
    c.put(
        key.as_str(),
        "stale-0000000000000000",
        Some(PutOptions::new().with_lease(stale)),
    )
    .await
    .unwrap();
    let mut revoker = c.clone();
    let revoke = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(600)).await;
        revoker.lease_revoke(stale).await.unwrap();
    });
    let mut a = GroupMember::join(c.clone(), &group, "a", &[topic.as_str()], TTL)
        .await
        .unwrap();

    let (assignment, _watch) = a.rebalance().await.unwrap();

    revoke.await.unwrap();
    assert_eq!(parts(&assignment), vec![(0, None), (1, None)]);
    let resp = c.get(key, None).await.unwrap();
    assert_eq!(
        resp.kvs()[0].value_str().unwrap(),
        a.membership().unwrap().consumer_id()
    );
    a.close().await.unwrap();
    delete_topic(&mut c, &topic).await;
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn persistent_conflict_gives_up_and_leaves_the_group() {
    let mut c = client().await;
    let (group, topic) = (fresh_name("g"), fresh_name("t"));
    put_partitions(&mut c, &topic, &[0]).await;
    // An owner key that never goes away (no lease).
    let key = owner_key(&group, &topic, 0).unwrap();
    c.put(key.as_str(), "other-0000000000000000", None)
        .await
        .unwrap();
    let mut a = GroupMember::join(c.clone(), &group, "a", &[topic.as_str()], TTL)
        .await
        .unwrap();

    let r = a.rebalance().await;

    assert!(matches!(r, Err(GroupError::RebalanceFailed)), "{r:?}");
    assert!(a.membership().is_none());
    let members = c
        .get(
            members_prefix(&group).unwrap(),
            Some(GetOptions::new().with_prefix()),
        )
        .await
        .unwrap();
    assert!(members.kvs().is_empty(), "member key revoked");
    let other = c.get(key, None).await.unwrap();
    assert_eq!(other.kvs().len(), 1, "release left the other owner's key");
    assert!(matches!(
        a.rebalance().await,
        Err(GroupError::RebalanceFailed)
    ));

    delete_group(&mut c, &group).await;
    delete_topic(&mut c, &topic).await;
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn resume_reads_committed_offsets() {
    let mut c = client().await;
    let (group, topic) = (fresh_name("g"), fresh_name("t"));
    put_partitions(&mut c, &topic, &[0, 1, 2]).await;
    c.put(offset_key(&group, &topic, 1).unwrap(), "42", None)
        .await
        .unwrap();
    c.put(offset_key(&group, &topic, 2).unwrap(), "bad", None)
        .await
        .unwrap();
    let mut a = GroupMember::join(c.clone(), &group, "a", &[topic.as_str()], TTL)
        .await
        .unwrap();

    let (assignment, _watch) = a.rebalance().await.unwrap();

    assert_eq!(
        parts(&assignment),
        vec![(0, None), (1, Some(42)), (2, None)]
    );
    a.close().await.unwrap();
    delete_group(&mut c, &group).await;
    delete_topic(&mut c, &topic).await;
}
