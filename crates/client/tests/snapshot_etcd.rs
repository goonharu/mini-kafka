//! The one-revision read against a real etcd (D13, etcd-keys.md §6 step 1).
//!
//! Ignored by default. Run with a local etcd:
//! `ETCD_ENDPOINTS=127.0.0.1:2379 cargo test -p mk-client --features group --test snapshot_etcd -- --ignored`
#![cfg(feature = "group")]

mod common;

use std::time::Duration;

use common::{client, current_revision, delete_topic, fresh_name, put_partitions};
use mk_client::group::{GroupSnapshot, Membership};

const TTL: Duration = Duration::from_secs(5);

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn read_returns_members_and_partitions_in_numeric_order() {
    let mut c = client().await;
    let (group, topic, other) = (fresh_name("g"), fresh_name("t"), fresh_name("o"));
    // Written in this order; etcd returns them in byte order 0, 1, 10, 2.
    let last_put = put_partitions(&mut c, &topic, &[2, 10, 0, 1]).await;
    let a = Membership::join(c.clone(), &group, "a", &[topic.as_str()], TTL)
        .await
        .unwrap();
    let b = Membership::join(
        c.clone(),
        &group,
        "b",
        &[topic.as_str(), other.as_str()],
        TTL,
    )
    .await
    .unwrap();

    let snap = GroupSnapshot::read(&mut c, &group, &[topic.as_str()])
        .await
        .unwrap();

    assert_eq!(snap.partitions_of(&topic), &[0, 1, 2, 10]);
    let mut ids = vec![a.consumer_id(), b.consumer_id()];
    ids.sort_unstable();
    assert_eq!(snap.members_of(&topic), ids);
    assert_eq!(snap.members_of(&other), vec![b.consumer_id()]);
    assert!(snap.revision() > last_put);
    assert!(snap.revision() <= current_revision(&mut c).await);

    a.close().await.unwrap();
    b.close().await.unwrap();
    delete_topic(&mut c, &topic).await;
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn read_ignores_groups_and_topics_that_share_a_name_prefix() {
    let mut c = client().await;
    let (group, topic) = (fresh_name("g"), fresh_name("t"));
    let (group2, topic2) = (format!("{group}2"), format!("{topic}2"));
    put_partitions(&mut c, &topic, &[0]).await;
    put_partitions(&mut c, &topic2, &[0, 1, 2]).await;
    let m = Membership::join(c.clone(), &group2, "x", &[topic.as_str()], TTL)
        .await
        .unwrap();

    let snap = GroupSnapshot::read(&mut c, &group, &[topic.as_str()])
        .await
        .unwrap();

    assert_eq!(snap.partitions_of(&topic), &[0]);
    assert!(snap.members_of(&topic).is_empty());

    m.close().await.unwrap();
    delete_topic(&mut c, &topic).await;
    delete_topic(&mut c, &topic2).await;
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn read_of_a_missing_topic_has_no_partitions() {
    let mut c = client().await;
    let (group, topic) = (fresh_name("g"), fresh_name("t"));

    let snap = GroupSnapshot::read(&mut c, &group, &[topic.as_str()])
        .await
        .unwrap();

    assert!(snap.partitions_of(&topic).is_empty());
    assert!(snap.members_of(&topic).is_empty());
    assert!(snap.revision() > 0);
}
