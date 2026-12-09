//! The watch from revision R + 1 against a real etcd (D13, etcd-keys.md §6 step 1).
//!
//! Ignored by default. Run one at a time (one test compacts etcd's history):
//! `ETCD_ENDPOINTS=127.0.0.1:2379 cargo test -p mk-client --features group --test watch_etcd -- --ignored --test-threads=1`
#![cfg(feature = "group")]

mod common;

use std::time::Duration;

use common::{client, current_revision, delete_topic, fresh_name, put_partitions};
use mk_client::group::{GroupError, GroupSnapshot, GroupWatch, Membership};

const TTL: Duration = Duration::from_secs(5);
/// How long a watch gets to report a change.
const FIRES: Duration = Duration::from_secs(3);
/// How long a watch must stay quiet to count as "no change".
const QUIET: Duration = Duration::from_secs(1);

async fn changed_within(w: &mut GroupWatch, limit: Duration) -> Option<Result<(), GroupError>> {
    tokio::time::timeout(limit, w.changed()).await.ok()
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn change_between_read_and_watch_is_reported() {
    let mut c = client().await;
    let (group, topic) = (fresh_name("g"), fresh_name("t"));
    put_partitions(&mut c, &topic, &[0]).await;
    let snap = GroupSnapshot::read(&mut c, &group, &[topic.as_str()])
        .await
        .unwrap();

    // After the read, before the watch exists.
    put_partitions(&mut c, &topic, &[1]).await;
    let mut w = GroupWatch::after(&mut c, &snap).await.unwrap();

    assert!(matches!(changed_within(&mut w, FIRES).await, Some(Ok(()))));
    delete_topic(&mut c, &topic).await;
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn member_join_and_leave_are_reported() {
    let mut c = client().await;
    let (group, topic) = (fresh_name("g"), fresh_name("t"));
    let snap = GroupSnapshot::read(&mut c, &group, &[topic.as_str()])
        .await
        .unwrap();
    let mut w = GroupWatch::after(&mut c, &snap).await.unwrap();

    let m = Membership::join(c.clone(), &group, "a", &[topic.as_str()], TTL)
        .await
        .unwrap();
    assert!(matches!(changed_within(&mut w, FIRES).await, Some(Ok(()))));

    m.close().await.unwrap();
    assert!(matches!(changed_within(&mut w, FIRES).await, Some(Ok(()))));
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn new_partition_of_a_subscribed_topic_is_reported() {
    let mut c = client().await;
    let (group, topic) = (fresh_name("g"), fresh_name("t"));
    let snap = GroupSnapshot::read(&mut c, &group, &[topic.as_str()])
        .await
        .unwrap();
    let mut w = GroupWatch::after(&mut c, &snap).await.unwrap();

    put_partitions(&mut c, &topic, &[0]).await;

    assert!(matches!(changed_within(&mut w, FIRES).await, Some(Ok(()))));
    delete_topic(&mut c, &topic).await;
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn changes_outside_the_watched_prefixes_are_not_reported() {
    let mut c = client().await;
    let (group, topic) = (fresh_name("g"), fresh_name("t"));
    let (group2, topic2) = (format!("{group}2"), format!("{topic}2"));
    let snap = GroupSnapshot::read(&mut c, &group, &[topic.as_str()])
        .await
        .unwrap();
    let mut w = GroupWatch::after(&mut c, &snap).await.unwrap();

    // Same name prefix, different group and topic.
    put_partitions(&mut c, &topic2, &[0]).await;
    let m = Membership::join(c.clone(), &group2, "x", &[topic.as_str()], TTL)
        .await
        .unwrap();

    assert!(changed_within(&mut w, QUIET).await.is_none());
    m.close().await.unwrap();
    delete_topic(&mut c, &topic2).await;
}

#[tokio::test]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn compacted_start_revision_is_an_error() {
    let mut c = client().await;
    let (group, topic) = (fresh_name("g"), fresh_name("t"));
    let snap = GroupSnapshot::read(&mut c, &group, &[topic.as_str()])
        .await
        .unwrap();
    put_partitions(&mut c, &topic, &[0, 1]).await;
    let now = current_revision(&mut c).await;
    c.compact(now, None).await.unwrap();

    let result = match GroupWatch::after(&mut c, &snap).await {
        Ok(mut w) => changed_within(&mut w, FIRES).await,
        Err(e) => Some(Err(e)),
    };

    assert!(
        matches!(result, Some(Err(GroupError::Etcd(_)))),
        "{result:?}"
    );
    delete_topic(&mut c, &topic).await;
}
