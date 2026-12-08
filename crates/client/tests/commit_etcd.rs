//! Guarded commits against a real etcd (D13, etcd-keys.md §7).
//!
//! Ignored by default. Run with a local etcd:
//! `ETCD_ENDPOINTS=127.0.0.1:2379 cargo test -p mk-client --features group --test commit_etcd -- --ignored`
#![cfg(feature = "group")]

mod common;

use std::time::Duration;

use common::{client, delete_group, delete_topic, fresh_name, put_partitions};
use etcd_client::Client;
use mk_client::group::{GroupError, GroupMember, PartitionOffset, offset_key, owner_key};

const TTL: Duration = Duration::from_secs(5);

fn offset(topic: &str, partition: i32, next_offset: i64) -> PartitionOffset {
    PartitionOffset {
        topic: topic.to_owned(),
        partition,
        next_offset,
    }
}

/// The stored committed offset of a partition, or `None` if the key is absent.
async fn stored(c: &mut Client, group: &str, topic: &str, p: i32) -> Option<String> {
    let resp = c
        .get(offset_key(group, topic, p).unwrap(), None)
        .await
        .unwrap();
    resp.kvs()
        .first()
        .map(|kv| kv.value_str().unwrap().to_owned())
}

/// A member of a fresh group that has rebalanced and owns every partition of
/// a fresh topic with `parts`.
async fn sole_owner(c: &mut Client, parts: &[i32]) -> (GroupMember, String, String) {
    let (group, topic) = (fresh_name("g"), fresh_name("t"));
    put_partitions(c, &topic, parts).await;
    let mut a = GroupMember::join(c.clone(), &group, "a", &[topic.as_str()], TTL)
        .await
        .unwrap();
    a.rebalance().await.unwrap();
    (a, group, topic)
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn commit_of_owned_partitions_stores_next_offsets() {
    let mut c = client().await;
    let (mut a, group, topic) = sole_owner(&mut c, &[0, 1]).await;

    a.commit(&[offset(&topic, 0, 5), offset(&topic, 1, 7)])
        .await
        .unwrap();

    assert_eq!(
        stored(&mut c, &group, &topic, 0).await.as_deref(),
        Some("5")
    );
    assert_eq!(
        stored(&mut c, &group, &topic, 1).await.as_deref(),
        Some("7")
    );
    a.close().await.unwrap();
    delete_group(&mut c, &group).await;
    delete_topic(&mut c, &topic).await;
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn partition_without_an_owner_key_is_not_owner() {
    let mut c = client().await;
    let (mut a, group, topic) = sole_owner(&mut c, &[0]).await;
    // Partition 5 has no owner key at all: its lease reads as 0, not ours.
    let missing = owner_key(&group, &topic, 5).unwrap();
    assert!(c.get(missing, None).await.unwrap().kvs().is_empty());

    let r = a.commit(&[offset(&topic, 5, 9)]).await;

    assert!(matches!(r, Err(GroupError::NotOwner)), "{r:?}");
    assert_eq!(stored(&mut c, &group, &topic, 5).await, None);
    a.close().await.unwrap();
    delete_group(&mut c, &group).await;
    delete_topic(&mut c, &topic).await;
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn one_foreign_partition_fails_the_whole_commit() {
    let mut c = client().await;
    let (mut a, group, topic) = sole_owner(&mut c, &[0]).await;
    // Partition 1 is owned by someone else (no lease, so it stays).
    c.put(
        owner_key(&group, &topic, 1).unwrap(),
        "other-0000000000000000",
        None,
    )
    .await
    .unwrap();

    let r = a
        .commit(&[offset(&topic, 0, 3), offset(&topic, 1, 4)])
        .await;

    assert!(matches!(r, Err(GroupError::NotOwner)), "{r:?}");
    assert_eq!(
        stored(&mut c, &group, &topic, 0).await,
        None,
        "all-or-nothing"
    );
    assert_eq!(stored(&mut c, &group, &topic, 1).await, None);
    a.close().await.unwrap();
    delete_group(&mut c, &group).await;
    delete_topic(&mut c, &topic).await;
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn old_owner_cannot_commit_after_a_takeover() {
    let mut c = client().await;
    let (mut a, group, topic) = sole_owner(&mut c, &[0, 1]).await;
    let mut b = GroupMember::join(c.clone(), &group, "b", &[topic.as_str()], TTL)
        .await
        .unwrap();
    let (ra, rb) = tokio::join!(a.rebalance(), b.rebalance());
    let (a_now, _) = ra.unwrap();
    let (b_now, _) = rb.unwrap();
    let mine = a_now.partitions[0].partition;
    let lost = b_now.partitions[0].partition;

    let r = a.commit(&[offset(&topic, lost, 8)]).await;
    assert!(matches!(r, Err(GroupError::NotOwner)), "{r:?}");
    assert_eq!(stored(&mut c, &group, &topic, lost).await, None);
    a.commit(&[offset(&topic, mine, 6)]).await.unwrap();
    assert_eq!(
        stored(&mut c, &group, &topic, mine).await.as_deref(),
        Some("6")
    );

    a.close().await.unwrap();
    b.close().await.unwrap();
    delete_group(&mut c, &group).await;
    delete_topic(&mut c, &topic).await;
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn commit_after_giving_up_is_not_owner() {
    let mut c = client().await;
    let (group, topic) = (fresh_name("g"), fresh_name("t"));
    put_partitions(&mut c, &topic, &[0]).await;
    c.put(
        owner_key(&group, &topic, 0).unwrap(),
        "other-0000000000000000",
        None,
    )
    .await
    .unwrap();
    let mut a = GroupMember::join(c.clone(), &group, "a", &[topic.as_str()], TTL)
        .await
        .unwrap();
    assert!(matches!(
        a.rebalance().await,
        Err(GroupError::RebalanceFailed)
    ));

    let r = a.commit(&[offset(&topic, 0, 1)]).await;

    assert!(matches!(r, Err(GroupError::NotOwner)), "{r:?}");
    assert_eq!(stored(&mut c, &group, &topic, 0).await, None);
    delete_group(&mut c, &group).await;
    delete_topic(&mut c, &topic).await;
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn empty_commit_is_ok() {
    let mut c = client().await;
    let (mut a, group, topic) = sole_owner(&mut c, &[0]).await;

    a.commit(&[]).await.unwrap();

    assert_eq!(stored(&mut c, &group, &topic, 0).await, None);
    a.close().await.unwrap();
    delete_group(&mut c, &group).await;
    delete_topic(&mut c, &topic).await;
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn committed_offset_comes_back_on_the_next_rebalance() {
    let mut c = client().await;
    let (mut a, group, topic) = sole_owner(&mut c, &[0, 1]).await;
    a.commit(&[offset(&topic, 1, 12)]).await.unwrap();

    let (assignment, _watch) = a.rebalance().await.unwrap();

    let committed: Vec<(i32, Option<i64>)> = assignment
        .partitions
        .iter()
        .map(|o| (o.partition, o.committed))
        .collect();
    assert_eq!(committed, vec![(0, None), (1, Some(12))]);
    a.close().await.unwrap();
    delete_group(&mut c, &group).await;
    delete_topic(&mut c, &topic).await;
}
