//! `PartitionReader` against the fake broker in `common`, holding one
//! partition of `chat`.

mod common;

use std::time::Duration;

use mk_stats::reader::{Event, FetchSettings, PartitionReader};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

const TOPIC: &str = "chat";

/// A broker whose partition 0 of `chat` holds one message per key.
async fn fake_broker(keys: &'static [&'static str]) -> String {
    common::fake_broker(TOPIC, 1, keys).await
}

/// Spawns a reader of `chat`/0 from `start`; returns its event receiver.
fn spawn_reader(addr: String, start: Option<i64>) -> mpsc::Receiver<Event> {
    let settings = FetchSettings {
        bootstrap: vec![addr],
        client_id: "stats-test".to_owned(),
        timeout: Duration::from_secs(2),
        max_wait_ms: 100,
    };
    let (tx, rx) = mpsc::channel(16);
    tokio::spawn(PartitionReader::new(settings, TOPIC.to_owned(), 0, start, tx).run());
    rx
}

async fn next_event(rx: &mut mpsc::Receiver<Event>) -> Event {
    tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("an event within 5 s")
        .expect("reader still running")
}

/// `(offsets, next, high_watermark)` of a Fetched event.
fn fetched(event: Event) -> (Vec<i64>, i64, i64) {
    match event {
        Event::Fetched {
            topic,
            partition,
            messages,
            next,
            high_watermark,
        } => {
            assert_eq!((topic.as_str(), partition), (TOPIC, 0));
            (
                messages.iter().map(|m| m.offset).collect(),
                next,
                high_watermark,
            )
        }
        other => panic!("expected Fetched, got {other:?}"),
    }
}

#[tokio::test]
async fn starts_at_the_earliest_offset_without_a_committed_one() {
    let addr = fake_broker(&["room1", "room2", "room1"]).await;
    let mut rx = spawn_reader(addr, None);
    assert_eq!(fetched(next_event(&mut rx).await), (vec![0, 1, 2], 3, 3));
    // Caught up: an empty Fetch still reports the position and high watermark.
    assert_eq!(fetched(next_event(&mut rx).await), (vec![], 3, 3));
}

#[tokio::test]
async fn starts_at_the_committed_offset() {
    let addr = fake_broker(&["room1", "room2", "room1"]).await;
    let mut rx = spawn_reader(addr, Some(2));
    assert_eq!(fetched(next_event(&mut rx).await), (vec![2], 3, 3));
}

#[tokio::test]
async fn committed_offset_past_the_end_resets_to_the_earliest() {
    let addr = fake_broker(&["room1", "room2"]).await;
    let mut rx = spawn_reader(addr, Some(10));
    match next_event(&mut rx).await {
        Event::Warning(text) => assert!(text.contains("out of range"), "{text}"),
        other => panic!("expected a warning, got {other:?}"),
    }
    assert_eq!(fetched(next_event(&mut rx).await), (vec![0, 1], 2, 2));
}

#[tokio::test]
async fn unreachable_broker_is_a_warning_not_a_failure() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    drop(listener);
    let mut rx = spawn_reader(addr, None);
    match next_event(&mut rx).await {
        Event::Warning(text) => assert!(text.starts_with("chat/0: "), "{text}"),
        other => panic!("expected a warning, got {other:?}"),
    }
}

#[tokio::test]
async fn reader_stops_when_the_receiver_is_dropped() {
    let addr = fake_broker(&["room1"]).await;
    let settings = FetchSettings {
        bootstrap: vec![addr],
        client_id: "stats-test".to_owned(),
        timeout: Duration::from_secs(2),
        max_wait_ms: 100,
    };
    let (tx, rx) = mpsc::channel(1);
    let handle = tokio::spawn(PartitionReader::new(settings, TOPIC.to_owned(), 0, None, tx).run());
    drop(rx);
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("reader returns")
        .unwrap();
}
