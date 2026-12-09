//! A watch whose start revision was compacted, against a real etcd (D13,
//! etcd-keys.md §6 step 1).
//!
//! Its own test binary on purpose: compaction is cluster-wide, so it would cancel
//! the watches of any etcd test running at the same time. `cargo test` runs test
//! binaries one after another, so the other etcd tests can run in parallel.
//!
//! Ignored by default. Run with a local etcd:
//! `ETCD_ENDPOINTS=127.0.0.1:2379 cargo test -p mk-client --features group --test watch_compaction_etcd -- --ignored`
#![cfg(feature = "group")]

mod common;

use std::time::Duration;

use common::{client, current_revision, delete_topic, fresh_name, put_partitions};
use mk_client::group::{GroupError, GroupSnapshot, GroupWatch};

/// How long a watch gets to report a change (or its cancellation).
const FIRES: Duration = Duration::from_secs(3);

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
        Ok(mut w) => tokio::time::timeout(FIRES, w.changed()).await.ok(),
        Err(e) => Some(Err(e)),
    };

    assert!(
        matches!(result, Some(Err(GroupError::Etcd(_)))),
        "{result:?}"
    );
    delete_topic(&mut c, &topic).await;
}
