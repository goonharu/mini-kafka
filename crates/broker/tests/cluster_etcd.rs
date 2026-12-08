//! Metadata reads and CreateTopic against a real etcd (D11, D12). Ignored by
//! default; run with
//!
//! ```text
//! ETCD_ENDPOINTS=127.0.0.1:2379 cargo test -p mk-broker --test cluster_etcd -- --ignored
//! ```
//!
//! Each test works under its own key root (`/mk-test-<pid>-<name>/`) and
//! deletes it, so tests never see a running cluster or each other.

use std::sync::Arc;

use etcd_client::{Client, DeleteOptions, PutOptions};
use mk_broker::cluster::{BrokerInfo, Cluster, CreateTopicError, PartitionInfo, TopicInfo};

async fn etcd() -> Client {
    let endpoints =
        std::env::var("ETCD_ENDPOINTS").expect("set ETCD_ENDPOINTS, e.g. 127.0.0.1:2379");
    let endpoints: Vec<String> = endpoints.split(',').map(|s| s.trim().to_owned()).collect();
    Client::connect(endpoints, None).await.unwrap()
}

/// A fresh, empty root for one test.
async fn root(client: &mut Client, name: &str) -> String {
    let root = format!("/mk-test-{}-{name}/", std::process::id());
    client
        .delete(root.as_str(), Some(DeleteOptions::new().with_prefix()))
        .await
        .unwrap();
    root
}

async fn cleanup(client: &mut Client, root: &str) {
    client
        .delete(root, Some(DeleteOptions::new().with_prefix()))
        .await
        .unwrap();
}

/// Registers a broker the way `registry` does: on a lease. Returns the lease.
async fn add_broker(client: &mut Client, root: &str, id: i32, addr: &str) -> i64 {
    let lease = client.lease_grant(30, None).await.unwrap().id();
    client
        .put(
            format!("{root}brokers/{id}"),
            addr,
            Some(PutOptions::new().with_lease(lease)),
        )
        .await
        .unwrap();
    lease
}

async fn get(client: &mut Client, key: String) -> Option<String> {
    let resp = client.get(key, None).await.unwrap();
    resp.kvs()
        .first()
        .map(|kv| kv.value_str().unwrap().to_owned())
}

#[tokio::test]
#[ignore = "needs etcd: set ETCD_ENDPOINTS"]
async fn create_topic_places_round_robin_in_one_transaction() {
    let mut client = etcd().await;
    let root = root(&mut client, "create").await;
    // Ids 2, 10, 3: numeric order is 2, 3, 10 (etcd's byte order is 10, 2, 3).
    for (id, addr) in [(2, "b2:9092"), (10, "b10:9092"), (3, "b3:9092")] {
        add_broker(&mut client, &root, id, addr).await;
    }
    let cluster = Cluster::with_root(client.clone(), &root);

    let placement = cluster.create_topic_with("chat", 6, |n| {
        assert_eq!(n, 3);
        1
    });
    assert_eq!(placement.await.unwrap(), [3, 10, 2, 3, 10, 2]);
    for (p, broker) in [3, 10, 2, 3, 10, 2].iter().enumerate() {
        assert_eq!(
            get(&mut client, cluster.partition_key("chat", p as i32)).await,
            Some(broker.to_string())
        );
    }
    assert_eq!(
        get(&mut client, cluster.partition_key("chat", 6)).await,
        None
    );

    // The random start is always one of the live brokers.
    let placement = cluster.create_topic("solo", 1).await.unwrap();
    assert!([2, 3, 10].contains(&placement[0]));
    cleanup(&mut client, &root).await;
}

#[tokio::test]
#[ignore = "needs etcd: set ETCD_ENDPOINTS"]
async fn create_topic_errors() {
    let mut client = etcd().await;
    let root = root(&mut client, "errors").await;
    let cluster = Cluster::with_root(client.clone(), &root);

    // Checks run before etcd: these fail even without brokers, and write nothing.
    let err = cluster.create_topic("Chat", 1).await.unwrap_err();
    assert_eq!(err.error_code().code(), 17, "{err}");
    for bad in [0, -1, 129] {
        let err = cluster.create_topic("chat", bad).await.unwrap_err();
        assert_eq!(err.error_code().code(), 37, "{err}");
    }
    let err = cluster.create_topic("chat", 1).await.unwrap_err();
    assert!(matches!(err, CreateTopicError::NoLiveBrokers), "{err}");
    assert_eq!(err.error_code().code(), -1);

    add_broker(&mut client, &root, 1, "b1:9092").await;
    cluster.create_topic("chat", 128).await.unwrap();
    let err = cluster.create_topic("chat", 3).await.unwrap_err();
    assert_eq!(err.error_code().code(), 36, "{err}");
    // The failed create changed nothing.
    let view = cluster.metadata(&["chat".into()]).await.unwrap();
    assert_eq!(view.topics[0].partitions.len(), 128);
    cleanup(&mut client, &root).await;
}

#[tokio::test]
#[ignore = "needs etcd: set ETCD_ENDPOINTS"]
async fn concurrent_creates_of_one_topic_have_one_winner() {
    let mut client = etcd().await;
    let root = root(&mut client, "race").await;
    add_broker(&mut client, &root, 1, "b1:9092").await;
    add_broker(&mut client, &root, 2, "b2:9092").await;
    let cluster = Arc::new(Cluster::with_root(client.clone(), &root));

    let tasks: Vec<_> = (0..8)
        .map(|i| {
            let cluster = Arc::clone(&cluster);
            tokio::spawn(async move { cluster.create_topic("chat", 1 + i % 4).await })
        })
        .collect();
    let mut ok = 0;
    for t in tasks {
        match t.await.unwrap() {
            Ok(_) => ok += 1,
            Err(e) => assert_eq!(e.error_code().code(), 36, "{e}"),
        }
    }
    assert_eq!(ok, 1);
    cleanup(&mut client, &root).await;
}

#[tokio::test]
#[ignore = "needs etcd: set ETCD_ENDPOINTS"]
async fn metadata_reports_live_brokers_and_pinned_leaders() {
    let mut client = etcd().await;
    let root = root(&mut client, "metadata").await;
    add_broker(&mut client, &root, 1, "b1:9092").await;
    let lease2 = add_broker(&mut client, &root, 2, "[fd00::2]:9093").await;
    add_broker(&mut client, &root, 10, "b10:9092").await;
    let cluster = Cluster::with_root(client.clone(), &root);
    // 12 partitions: keys "10" and "11" sort before "2" in etcd.
    cluster.create_topic_with("chat", 12, |_| 0).await.unwrap();
    cluster.create_topic_with("audit", 1, |_| 2).await.unwrap();

    let view = cluster.metadata(&[]).await.unwrap();
    assert!(view.revision > 0);
    assert_eq!(
        view.brokers,
        [
            BrokerInfo {
                id: 1,
                host: "b1".into(),
                port: 9092
            },
            BrokerInfo {
                id: 2,
                host: "fd00::2".into(),
                port: 9093
            },
            BrokerInfo {
                id: 10,
                host: "b10".into(),
                port: 9092
            },
        ]
    );
    let names: Vec<&str> = view.topics.iter().map(|t| t.name.as_str()).collect();
    assert_eq!(names, ["audit", "chat"]);
    let chat = &view.topics[1];
    let ids: Vec<i32> = chat.partitions.iter().map(|p| p.id).collect();
    assert_eq!(ids, (0..12).collect::<Vec<_>>());
    assert_eq!(chat.partitions[4], PartitionInfo { id: 4, leader: 2 });

    // Broker 2 dies: its partitions stay placed on it but report leader -1 (D12).
    client.lease_revoke(lease2).await.unwrap();
    let view = cluster
        .metadata(&["chat".into(), "missing".into()])
        .await
        .unwrap();
    assert_eq!(view.brokers.len(), 2);
    assert_eq!(view.topics.len(), 1, "a missing topic is left out (D1)");
    let TopicInfo { name, partitions } = &view.topics[0];
    assert_eq!(name, "chat");
    let leaders: Vec<i32> = partitions.iter().map(|p| p.leader).collect();
    assert_eq!(leaders, [1, -1, 10, 1, -1, 10, 1, -1, 10, 1, -1, 10]);
    cleanup(&mut client, &root).await;
}
