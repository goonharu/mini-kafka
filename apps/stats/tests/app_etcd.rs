//! The group loop against a real etcd and the fake broker in `common`.
//!
//! Ignored by default. Run with a local etcd:
//! `ETCD_ENDPOINTS=127.0.0.1:2379 cargo test -p mk-stats --test app_etcd -- --ignored --test-threads=1`

mod common;

use std::time::Duration;

use common::{fake_broker, fresh_name};
use etcd_client::{Client, DeleteOptions, GetOptions};
use mk_client::group::{members_prefix, offset_key};
use mk_stats::app::run_until;
use mk_stats::config::Config;

fn endpoints() -> Vec<String> {
    std::env::var("ETCD_ENDPOINTS")
        .expect("set ETCD_ENDPOINTS, e.g. 127.0.0.1:2379")
        .split(',')
        .map(str::to_owned)
        .collect()
}

async fn delete_prefix(c: &mut Client, prefix: String) {
    c.delete(prefix, Some(DeleteOptions::new().with_prefix()))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn reads_every_partition_commits_and_leaves_on_shutdown() {
    let mut c = Client::connect(endpoints(), None).await.unwrap();
    let (group, topic) = (fresh_name("g"), fresh_name("t"));
    for p in 0..2 {
        c.put(format!("/mk/topics/{topic}/partitions/{p}"), "1", None)
            .await
            .unwrap();
    }
    let addr = fake_broker(&topic, 2, &["room1", "room2", "room1"]).await;
    let config = Config {
        bootstrap: vec![addr],
        etcd_endpoints: endpoints(),
        group: group.clone(),
        topics: vec![topic.clone()],
        interval: Duration::from_secs(1),
    };

    // At least two ticks, then the shutdown path (final commit and close).
    run_until(config, tokio::time::sleep(Duration::from_millis(3_500)))
        .await
        .unwrap();

    for p in 0..2 {
        let resp = c
            .get(offset_key(&group, &topic, p).unwrap(), None)
            .await
            .unwrap();
        assert_eq!(
            resp.kvs().first().map(|kv| kv.value_str().unwrap()),
            Some("3"),
            "partition {p} committed past its 3 messages"
        );
    }
    let members = c
        .get(
            members_prefix(&group).unwrap(),
            Some(GetOptions::new().with_prefix()),
        )
        .await
        .unwrap();
    assert!(members.kvs().is_empty(), "member key revoked on shutdown");

    delete_prefix(&mut c, format!("/mk/groups/{group}/")).await;
    delete_prefix(&mut c, format!("/mk/topics/{topic}/")).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs etcd at ETCD_ENDPOINTS"]
async fn resumes_from_the_committed_offset() {
    let mut c = Client::connect(endpoints(), None).await.unwrap();
    let (group, topic) = (fresh_name("g"), fresh_name("t"));
    c.put(format!("/mk/topics/{topic}/partitions/0"), "1", None)
        .await
        .unwrap();
    // Already committed up to 2 of 3: only offset 2 is left.
    c.put(offset_key(&group, &topic, 0).unwrap(), "2", None)
        .await
        .unwrap();
    let addr = fake_broker(&topic, 1, &["room1", "room2", "room1"]).await;
    let config = Config {
        bootstrap: vec![addr],
        etcd_endpoints: endpoints(),
        group: group.clone(),
        topics: vec![topic.clone()],
        interval: Duration::from_secs(1),
    };

    run_until(config, tokio::time::sleep(Duration::from_millis(2_500)))
        .await
        .unwrap();

    let resp = c
        .get(offset_key(&group, &topic, 0).unwrap(), None)
        .await
        .unwrap();
    assert_eq!(resp.kvs()[0].value_str().unwrap(), "3");

    delete_prefix(&mut c, format!("/mk/groups/{group}/")).await;
    delete_prefix(&mut c, format!("/mk/topics/{topic}/")).await;
}

#[tokio::test]
async fn invalid_group_name_stops_the_app() {
    // etcd-client connects lazily (assumption, checked by this test passing
    // without etcd); the name check fails before any etcd request.
    let config = Config {
        bootstrap: vec!["127.0.0.1:1".to_owned()],
        etcd_endpoints: vec!["127.0.0.1:1".to_owned()],
        group: "bad/name".to_owned(),
        topics: vec!["chat".to_owned()],
        interval: Duration::from_secs(1),
    };
    let r = tokio::time::timeout(
        Duration::from_secs(5),
        run_until(config, std::future::pending()),
    )
    .await
    .expect("returns at once");
    assert!(r.unwrap_err().to_string().contains("invalid group"));
}
