//! `PartitionReader` against a fake single broker holding one partition of
//! `chat` in memory. The broker answers Fetch at once (no long-poll).

use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures_util::{SinkExt, StreamExt};
use mk_protocol::{
    BrokerMetadata, ErrorCode, FetchResponse, ListOffsetsRequest, ListOffsetsResponse, Message,
    MetadataResponse, PartitionMetadata, Request, Response, TopicMetadata, encode_message_set,
    frame_codec,
};
use mk_stats::reader::{Event, FetchSettings, PartitionReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_util::codec::Framed;

const TOPIC: &str = "chat";

/// Starts a broker whose partition 0 holds one message per key, at offsets
/// 0, 1, 2, ...; returns its address.
async fn fake_broker(keys: &'static [&'static str]) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(serve(stream, addr.port(), keys));
        }
    });
    addr.to_string()
}

async fn serve(stream: TcpStream, port: u16, keys: &'static [&'static str]) {
    let log: Vec<Message> = keys
        .iter()
        .zip(0..)
        .map(|(k, offset)| Message {
            offset,
            timestamp: 0,
            key: Some(Bytes::from_static(k.as_bytes())),
            value: Some(Bytes::from_static(b"hi")),
        })
        .collect();
    let mut framed = Framed::new(stream, frame_codec());
    while let Some(Ok(frame)) = framed.next().await {
        let (header, request) = Request::decode(frame).unwrap();
        let response = handle(request, port, &log);
        let mut out = BytesMut::new();
        response.encode(header.correlation_id, &mut out).unwrap();
        if framed.send(out.freeze()).await.is_err() {
            return;
        }
    }
}

fn handle(request: Request, port: u16, log: &[Message]) -> Response {
    let high_watermark = i64::try_from(log.len()).unwrap();
    match request {
        Request::Metadata(_) => MetadataResponse {
            brokers: vec![BrokerMetadata {
                id: 1,
                host: "127.0.0.1".to_owned(),
                port,
            }],
            topics: vec![TopicMetadata {
                name: TOPIC.to_owned(),
                partitions: vec![PartitionMetadata { id: 0, leader: 1 }],
            }],
        }
        .into(),
        Request::ListOffsets(req) => {
            let offset = match req.time {
                ListOffsetsRequest::EARLIEST => 0,
                ListOffsetsRequest::LATEST => high_watermark,
                _ => return ListOffsetsResponse::failed(ErrorCode::Unknown).into(),
            };
            ListOffsetsResponse {
                error: ErrorCode::None,
                offset,
            }
            .into()
        }
        Request::Fetch(req) => {
            if req.offset < 0 || req.offset > high_watermark {
                return FetchResponse::failed(ErrorCode::OffsetOutOfRange).into();
            }
            let start = usize::try_from(req.offset).unwrap();
            let mut set = BytesMut::new();
            encode_message_set(&mut set, &log[start..]).unwrap();
            FetchResponse {
                error: ErrorCode::None,
                high_watermark,
                message_set: set.freeze(),
            }
            .into()
        }
        other => panic!("unexpected request {other:?}"),
    }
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
