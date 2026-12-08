//! A fake single broker for the stats tests: every partition of one topic
//! holds the same in-memory log, one message per key at offsets 0, 1, 2, ...
//! It answers Fetch at once (no long-poll).
#![allow(dead_code)]

use std::time::{SystemTime, UNIX_EPOCH};

use bytes::{Bytes, BytesMut};
use futures_util::{SinkExt, StreamExt};
use mk_protocol::{
    BrokerMetadata, ErrorCode, FetchResponse, ListOffsetsRequest, ListOffsetsResponse, Message,
    MetadataResponse, PartitionMetadata, Request, Response, TopicMetadata, encode_message_set,
    frame_codec,
};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::Framed;

/// Starts the broker for `topic` with `partitions` partitions; returns its
/// address.
pub async fn fake_broker(topic: &str, partitions: i32, keys: &'static [&'static str]) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let topic = topic.to_owned();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(serve(stream, addr.port(), topic.clone(), partitions, keys));
        }
    });
    addr.to_string()
}

async fn serve(
    stream: TcpStream,
    port: u16,
    topic: String,
    partitions: i32,
    keys: &'static [&'static str],
) {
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
        let response = handle(request, port, &topic, partitions, &log);
        let mut out = BytesMut::new();
        response.encode(header.correlation_id, &mut out).unwrap();
        if framed.send(out.freeze()).await.is_err() {
            return;
        }
    }
}

fn handle(request: Request, port: u16, topic: &str, partitions: i32, log: &[Message]) -> Response {
    let high_watermark = i64::try_from(log.len()).unwrap();
    let known = |t: &str, p: i32| t == topic && (0..partitions).contains(&p);
    match request {
        Request::Metadata(_) => MetadataResponse {
            brokers: vec![BrokerMetadata {
                id: 1,
                host: "127.0.0.1".to_owned(),
                port,
            }],
            topics: vec![TopicMetadata {
                name: topic.to_owned(),
                partitions: (0..partitions)
                    .map(|id| PartitionMetadata { id, leader: 1 })
                    .collect(),
            }],
        }
        .into(),
        Request::ListOffsets(req) => {
            if !known(&req.topic, req.partition) {
                return ListOffsetsResponse::failed(ErrorCode::UnknownTopicOrPartition).into();
            }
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
            if !known(&req.topic, req.partition) {
                return FetchResponse::failed(ErrorCode::UnknownTopicOrPartition).into();
            }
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

/// A lowercase name (valid as a group or a topic) no other test run uses.
pub fn fresh_name(tag: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("test-{tag}-{}-{nanos}", std::process::id())
}
