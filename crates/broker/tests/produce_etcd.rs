//! Produce against real placements in etcd (D11): errors 3 and 6, and lazy
//! log creation for owned partitions only. Ignored by default; run with
//!
//! ```text
//! ETCD_ENDPOINTS=127.0.0.1:2379 cargo test -p mk-broker --test produce_etcd -- --ignored
//! ```
//!
//! Each test works under its own key root (`/mk-test-<pid>-<name>/`) and
//! deletes it.

use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use etcd_client::{Client, DeleteOptions};
use mk_broker::cluster::Cluster;
use mk_broker::dispatch::Dispatcher;
use mk_broker::partitions::Partitions;
use mk_protocol::{
    ErrorCode, Message, ProduceRequest, ProduceResponse, Request, Response, encode_message_set,
};
use mk_storage::{LogConfig, LogManager};

/// This broker's id in the tests; partitions placed on 2 belong to another.
const ME: i32 = 1;

async fn etcd() -> Client {
    let endpoints =
        std::env::var("ETCD_ENDPOINTS").expect("set ETCD_ENDPOINTS, e.g. 127.0.0.1:2379");
    let endpoints: Vec<String> = endpoints.split(',').map(|s| s.trim().to_owned()).collect();
    Client::connect(endpoints, None).await.unwrap()
}

/// A fresh root with topic `chat`: partition 0 on [`ME`], 1 on broker 2.
async fn setup(client: &mut Client, name: &str) -> String {
    let root = format!("/mk-test-{}-{name}/", std::process::id());
    cleanup(client, &root).await;
    for (partition, broker) in [(0, ME), (1, 2)] {
        client
            .put(
                format!("{root}topics/chat/partitions/{partition}"),
                broker.to_string(),
                None,
            )
            .await
            .unwrap();
    }
    root
}

async fn cleanup(client: &mut Client, root: &str) {
    client
        .delete(root, Some(DeleteOptions::new().with_prefix()))
        .await
        .unwrap();
}

fn produce(topic: &str, partition: i32, value: &[u8]) -> Request {
    let mut message_set = BytesMut::new();
    encode_message_set(
        &mut message_set,
        &[Message {
            offset: 0,
            timestamp: 1_765_000_000_000,
            key: None,
            value: Some(Bytes::copy_from_slice(value)),
        }],
    )
    .unwrap();
    ProduceRequest {
        topic: topic.into(),
        partition,
        message_set,
    }
    .into()
}

async fn answer(d: &Dispatcher, request: Request) -> ProduceResponse {
    match d.respond(request).await {
        Some(Response::Produce(r)) => r,
        other => panic!("expected a Produce answer, got {other:?}"),
    }
}

#[tokio::test]
#[ignore = "needs etcd: set ETCD_ENDPOINTS"]
async fn produce_checks_placement_and_creates_owned_logs_lazily() {
    let mut client = etcd().await;
    let root = setup(&mut client, "produce").await;
    let dir = tempfile::tempdir().unwrap();
    let logs = Arc::new(LogManager::open(dir.path(), LogConfig::default()).unwrap());
    let cluster = Cluster::with_root(client.clone(), &root);
    let d = Dispatcher::new(
        cluster.clone(),
        Partitions::new(ME, cluster, Arc::clone(&logs)),
    );

    // Owned: created on first use, then appended to.
    assert!(logs.get("chat", 0).is_none());
    let r = answer(&d, produce("chat", 0, b"a")).await;
    assert_eq!((r.error, r.base_offset), (ErrorCode::None, 0));
    assert!(dir.path().join("chat-0").is_dir());
    let r = answer(&d, produce("chat", 0, b"b")).await;
    assert_eq!((r.error, r.base_offset), (ErrorCode::None, 1));

    // Placed on another broker: 6, no log here.
    let r = answer(&d, produce("chat", 1, b"x")).await;
    assert_eq!(
        (r.error, r.base_offset),
        (ErrorCode::NotLeaderForPartition, -1)
    );
    assert!(logs.get("chat", 1).is_none());
    assert!(!dir.path().join("chat-1").exists());

    // No such partition, no such topic: 3, no log.
    for (topic, partition) in [("chat", 2), ("nope", 0)] {
        let r = answer(&d, produce(topic, partition, b"x")).await;
        assert_eq!(
            r.error,
            ErrorCode::UnknownTopicOrPartition,
            "{topic} {partition}"
        );
        assert!(logs.get(topic, partition).is_none());
    }
    cleanup(&mut client, &root).await;
}

/// Many first requests for one owned partition through the full check
/// (etcd read, then `get_or_create`): one log, offsets all distinct.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs etcd: set ETCD_ENDPOINTS"]
async fn racing_first_produces_share_one_log() {
    let mut client = etcd().await;
    let root = setup(&mut client, "race").await;
    let dir = tempfile::tempdir().unwrap();
    let logs = Arc::new(LogManager::open(dir.path(), LogConfig::default()).unwrap());
    let cluster = Cluster::with_root(client.clone(), &root);
    let partitions = Partitions::new(ME, cluster.clone(), Arc::clone(&logs));
    let d = Arc::new(Dispatcher::new(cluster, partitions.clone()));

    // Half the tasks produce, half just open the log: all race on creation.
    let tasks: Vec<_> = (0..16)
        .map(|i| {
            let d = Arc::clone(&d);
            let partitions = partitions.clone();
            tokio::spawn(async move {
                if i % 2 == 0 {
                    let r = answer(&d, produce("chat", 0, b"r")).await;
                    assert_eq!(r.error, ErrorCode::None);
                    (Some(r.base_offset), None)
                } else {
                    (None, Some(partitions.log("chat", 0).await.unwrap()))
                }
            })
        })
        .collect();
    let mut offsets = Vec::new();
    let mut opened = Vec::new();
    for task in tasks {
        let (offset, log) = task.await.unwrap();
        offsets.extend(offset);
        opened.extend(log);
    }
    offsets.sort_unstable();
    assert_eq!(offsets, (0..8).collect::<Vec<i64>>());
    let log = logs.get("chat", 0).unwrap();
    assert_eq!(log.high_watermark(), 8);
    assert!(opened.iter().all(|l| Arc::ptr_eq(l, &log)));
    cleanup(&mut client, &root).await;
}

/// After a restart: reopened partitions are checked against etcd once.
/// Ours → offsets continue; placed elsewhere → 6; topic gone from etcd → 3;
/// failed to reopen → -1. No reopened file is touched by a refusal.
#[tokio::test]
#[ignore = "needs etcd: set ETCD_ENDPOINTS"]
async fn reopened_partitions_are_checked_against_etcd_once() {
    let mut client = etcd().await;
    let root = setup(&mut client, "reopen").await; // chat: 0 on ME, 1 on broker 2
    client
        .put(
            format!("{root}topics/chat/partitions/2"),
            ME.to_string(),
            None,
        )
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();

    // Before the restart: four logs with two messages each.
    let logs = LogManager::open(dir.path(), LogConfig::default()).unwrap();
    for (topic, partition) in [("chat", 0), ("chat", 1), ("chat", 2), ("gone", 0)] {
        let log = logs.get_or_create(topic, partition).unwrap();
        for value in [b"one", b"two"] {
            let Request::Produce(req) = produce(topic, partition, value) else {
                unreachable!()
            };
            log.append(&mut req.message_set.clone()).unwrap();
        }
    }
    drop(logs);
    // chat-2 is corrupted before its tail: it fails to reopen.
    let corrupt = dir.path().join("chat-2/00000000000000000000.log");
    let mut bytes = std::fs::read(&corrupt).unwrap();
    bytes[20] ^= 1;
    std::fs::write(&corrupt, &bytes).unwrap();
    let before: Vec<Vec<u8>> = ["chat-1", "gone-0"]
        .iter()
        .map(|d| std::fs::read(dir.path().join(d).join("00000000000000000000.log")).unwrap())
        .collect();

    // The restart.
    let logs = Arc::new(LogManager::open(dir.path(), LogConfig::default()).unwrap());
    let cluster = Cluster::with_root(client.clone(), &root);
    let d = Dispatcher::new(
        cluster.clone(),
        Partitions::new(ME, cluster, Arc::clone(&logs)),
    );

    let r = answer(&d, produce("chat", 0, b"three")).await;
    assert_eq!((r.error, r.base_offset), (ErrorCode::None, 2));
    let r = answer(&d, produce("chat", 1, b"x")).await;
    assert_eq!(r.error, ErrorCode::NotLeaderForPartition);
    let r = answer(&d, produce("gone", 0, b"x")).await;
    assert_eq!(r.error, ErrorCode::UnknownTopicOrPartition);
    let r = answer(&d, produce("chat", 2, b"x")).await;
    assert_eq!(r.error, ErrorCode::Unknown);

    // Refused partitions: files untouched, logs still not appended to.
    for (d_name, old) in ["chat-1", "gone-0"].iter().zip(&before) {
        let now = std::fs::read(dir.path().join(d_name).join("00000000000000000000.log")).unwrap();
        assert_eq!(&now, old, "{d_name}");
    }
    assert_eq!(std::fs::read(&corrupt).unwrap(), bytes);

    // Confirmed once: chat-0 keeps serving even with the placement gone.
    cleanup(&mut client, &root).await;
    let r = answer(&d, produce("chat", 0, b"four")).await;
    assert_eq!((r.error, r.base_offset), (ErrorCode::None, 3));
}
