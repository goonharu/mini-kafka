//! Helpers shared by the etcd integration tests. Each test binary uses a subset.
#![allow(dead_code)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use etcd_client::{Client, GetOptions};

/// Connects to the etcd at `ETCD_ENDPOINTS` (comma-separated).
pub async fn client() -> Client {
    let endpoints =
        std::env::var("ETCD_ENDPOINTS").expect("set ETCD_ENDPOINTS, e.g. 127.0.0.1:2379");
    let endpoints: Vec<&str> = endpoints.split(',').collect();
    Client::connect(endpoints, None)
        .await
        .expect("connect to etcd")
}

/// A lowercase name (valid as a group or a topic) that no other test uses, in this
/// run or any other. The process id and time separate runs; the counter separates
/// calls within one run, so tests running in parallel never share a key.
pub fn fresh_name(tag: &str) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("test-{tag}-{}-{nanos}-{n}", std::process::id())
}

/// Writes `/mk/topics/<topic>/partitions/<p>` -> "1" for each `p`; returns the
/// etcd revision of the last write.
pub async fn put_partitions(c: &mut Client, topic: &str, parts: &[i32]) -> i64 {
    let mut rev = 0;
    for p in parts {
        let key = format!("/mk/topics/{topic}/partitions/{p}");
        let resp = c.put(key, "1", None).await.unwrap();
        rev = resp.header().unwrap().revision();
    }
    rev
}

/// Deletes every key of `topic`.
pub async fn delete_topic(c: &mut Client, topic: &str) {
    let prefix = format!("/mk/topics/{topic}/");
    c.delete(
        prefix,
        Some(etcd_client::DeleteOptions::new().with_prefix()),
    )
    .await
    .unwrap();
}

/// Deletes every key of `group` (committed offsets have no lease).
pub async fn delete_group(c: &mut Client, group: &str) {
    let prefix = format!("/mk/groups/{group}/");
    c.delete(
        prefix,
        Some(etcd_client::DeleteOptions::new().with_prefix()),
    )
    .await
    .unwrap();
}

/// The current etcd revision.
pub async fn current_revision(c: &mut Client) -> i64 {
    let resp = c
        .get(
            "/mk/",
            Some(
                GetOptions::new()
                    .with_prefix()
                    .with_keys_only()
                    .with_limit(1),
            ),
        )
        .await
        .unwrap();
    resp.header().unwrap().revision()
}
