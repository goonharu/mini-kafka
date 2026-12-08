//! End-to-end producer tests against a fake single broker.
//!
//! The fake broker speaks the real wire protocol through `mk-protocol`: it
//! decodes requests, runs `assign_offsets` on produced sets and keeps an
//! in-memory log, so these tests exercise both crates together. Hooks let a
//! test make it fail requests or drop connections.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use bytes::BytesMut;
use futures_util::{SinkExt, StreamExt};
use mk_client::{ClientError, Delivery, Producer, ProducerConfig, Record};
use mk_protocol::{
    BrokerMetadata, ErrorCode, Message, MetadataResponse, PartitionMetadata, ProduceResponse,
    Request, Response, TopicMetadata, assign_offsets, decode_message_set, frame_codec,
};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::Framed;

const TOPIC: &str = "chat";

#[derive(Default)]
struct State {
    partitions: i32,
    log: HashMap<i32, Vec<Message>>,
    produce_requests: usize,
    metadata_requests: usize,
    /// Answer the next Produce requests with these codes instead of appending.
    fail_next: VecDeque<ErrorCode>,
    /// Append the next N Produce requests, then close without answering.
    drop_after_append: usize,
}

struct FakeBroker {
    addr: String,
    state: Arc<Mutex<State>>,
}

impl FakeBroker {
    async fn start(partitions: i32) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(State {
            partitions,
            ..State::default()
        }));
        let shared = Arc::clone(&state);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(serve(stream, addr.port(), Arc::clone(&shared)));
            }
        });
        Self {
            addr: addr.to_string(),
            state,
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    fn values(&self, partition: i32) -> Vec<String> {
        self.state()
            .log
            .get(&partition)
            .map(|log| {
                log.iter()
                    .map(|m| String::from_utf8(m.value.clone().unwrap().to_vec()).unwrap())
                    .collect()
            })
            .unwrap_or_default()
    }

    fn config(&self) -> ProducerConfig {
        ProducerConfig {
            bootstrap: vec![self.addr.clone()],
            retry_backoff: Duration::from_millis(10),
            request_timeout: Duration::from_secs(5),
            ..ProducerConfig::default()
        }
    }

    async fn producer(&self) -> Producer {
        Producer::connect(self.config()).await.unwrap()
    }
}

async fn serve(stream: TcpStream, port: u16, state: Arc<Mutex<State>>) {
    let mut framed = Framed::new(stream, frame_codec());
    while let Some(Ok(frame)) = framed.next().await {
        let (header, request) = Request::decode(frame).unwrap();
        let Some(response) = handle(request, port, &state) else {
            return; // drop the connection without answering
        };
        let mut out = BytesMut::new();
        response.encode(header.correlation_id, &mut out).unwrap();
        if framed.send(out.freeze()).await.is_err() {
            return;
        }
    }
}

fn handle(request: Request, port: u16, state: &Mutex<State>) -> Option<Response> {
    let mut guard = state.lock().unwrap();
    let s = &mut *guard;
    match request {
        Request::Metadata(req) => {
            s.metadata_requests += 1;
            let wanted = req.topics.is_empty() || req.topics.iter().any(|t| t == TOPIC);
            let topics = if wanted {
                vec![TopicMetadata {
                    name: TOPIC.to_owned(),
                    partitions: (0..s.partitions)
                        .map(|id| PartitionMetadata { id, leader: 1 })
                        .collect(),
                }]
            } else {
                vec![]
            };
            Some(
                MetadataResponse {
                    brokers: vec![BrokerMetadata {
                        id: 1,
                        host: "127.0.0.1".to_owned(),
                        port,
                    }],
                    topics,
                }
                .into(),
            )
        }
        Request::Produce(mut req) => {
            s.produce_requests += 1;
            if let Some(code) = s.fail_next.pop_front() {
                return Some(ProduceResponse::failed(code).into());
            }
            if req.topic != TOPIC || !(0..s.partitions).contains(&req.partition) {
                return Some(ProduceResponse::failed(ErrorCode::UnknownTopicOrPartition).into());
            }
            let log = s.log.entry(req.partition).or_default();
            let base_offset = i64::try_from(log.len()).unwrap();
            if assign_offsets(&mut req.message_set, base_offset).is_err() {
                return Some(ProduceResponse::failed(ErrorCode::CorruptMessage).into());
            }
            log.extend(decode_message_set(req.message_set.freeze()).unwrap());
            if s.drop_after_append > 0 {
                s.drop_after_append -= 1;
                return None;
            }
            Some(
                ProduceResponse {
                    error: ErrorCode::None,
                    base_offset,
                }
                .into(),
            )
        }
        other => panic!("fake broker got an unexpected request: {other:?}"),
    }
}

/// Queues every record, then awaits every delivery.
async fn send_all(producer: &Producer, records: Vec<Record>) -> Vec<Delivery> {
    let mut deliveries = Vec::new();
    for record in records {
        deliveries.push(producer.send(record).await.unwrap());
    }
    deliveries
}

#[tokio::test]
async fn keyed_record_lands_in_its_hash_partition() {
    let broker = FakeBroker::start(3).await;
    let producer = broker.producer().await;
    let meta = producer
        .send(Record::new(TOPIC, "hello").with_key("room-1"))
        .await
        .unwrap()
        .await
        .unwrap();
    let expected = i32::try_from(crc32fast::hash(b"room-1") % 3).unwrap();
    assert_eq!(meta.topic, TOPIC);
    assert_eq!(meta.partition, expected);
    assert_eq!(meta.offset, 0);
    assert_eq!(broker.values(expected), ["hello"]);
    let stored = broker.state().log[&expected][0].clone();
    assert_eq!(stored.key.as_deref(), Some(&b"room-1"[..]));
    assert!(
        stored.timestamp > 1_735_689_600_000,
        "producer sets CreateTime"
    );
}

#[tokio::test]
async fn same_key_keeps_send_order() {
    let broker = FakeBroker::start(3).await;
    let producer = broker.producer().await;
    let records = (0..50)
        .map(|i| Record::new(TOPIC, format!("m{i}")).with_key("room"))
        .collect();
    let deliveries = send_all(&producer, records).await;
    let mut partition = None;
    for (i, delivery) in deliveries.into_iter().enumerate() {
        let meta = delivery.await.unwrap();
        assert_eq!(meta.offset, i64::try_from(i).unwrap());
        assert_eq!(*partition.get_or_insert(meta.partition), meta.partition);
    }
    let expected: Vec<String> = (0..50).map(|i| format!("m{i}")).collect();
    assert_eq!(broker.values(partition.unwrap()), expected);
}

#[tokio::test]
async fn records_queued_together_share_one_request_per_partition() {
    let broker = FakeBroker::start(3).await;
    let producer = Producer::connect(ProducerConfig {
        linger: Duration::from_secs(10),
        ..broker.config()
    })
    .await
    .unwrap();
    let records = (0..100)
        .map(|i| Record::new(TOPIC, format!("{i}")))
        .collect();
    let deliveries = send_all(&producer, records).await;
    producer.flush().await.unwrap();
    for delivery in deliveries {
        delivery.await.unwrap();
    }
    assert_eq!(broker.state().produce_requests, 3);
    let sizes: Vec<usize> = (0..3).map(|p| broker.values(p).len()).collect();
    assert_eq!(sizes, [34, 33, 33]);
}

#[tokio::test]
async fn explicit_partition_wins_and_keyless_records_rotate() {
    let broker = FakeBroker::start(3).await;
    let producer = broker.producer().await;
    let pinned = producer
        .send(Record::new(TOPIC, "x").with_key("room-1").with_partition(2))
        .await
        .unwrap();
    assert_eq!(pinned.await.unwrap().partition, 2);

    let records = (0..3).map(|i| Record::new(TOPIC, format!("{i}"))).collect();
    let mut partitions = Vec::new();
    for delivery in send_all(&producer, records).await {
        partitions.push(delivery.await.unwrap().partition);
    }
    assert_eq!(partitions, [0, 1, 2]);
}

#[tokio::test]
async fn explicit_timestamp_is_kept() {
    let broker = FakeBroker::start(1).await;
    let producer = broker.producer().await;
    let delivery = producer
        .send(Record::new(TOPIC, "t").with_timestamp(42))
        .await
        .unwrap();
    delivery.await.unwrap();
    assert_eq!(broker.state().log[&0][0].timestamp, 42);
}

#[tokio::test]
async fn unknown_topic_fails_after_one_refresh() {
    let broker = FakeBroker::start(1).await;
    let producer = broker.producer().await;
    let before = broker.state().metadata_requests;
    let result = producer.send(Record::new("nope", "x")).await.unwrap().await;
    assert!(matches!(result, Err(ClientError::UnknownTopic(t)) if t == "nope"));
    assert_eq!(broker.state().metadata_requests, before + 1);
    assert_eq!(broker.state().produce_requests, 0);
}

#[tokio::test]
async fn unknown_partition_fails() {
    let broker = FakeBroker::start(2).await;
    let producer = broker.producer().await;
    let result = producer
        .send(Record::new(TOPIC, "x").with_partition(5))
        .await
        .unwrap()
        .await;
    assert!(matches!(
        result,
        Err(ClientError::UnknownPartition { partition: 5, .. })
    ));
}

#[tokio::test]
async fn not_leader_is_retried_after_a_metadata_refresh() {
    let broker = FakeBroker::start(1).await;
    let producer = broker.producer().await;
    broker.state().fail_next.extend([
        ErrorCode::NotLeaderForPartition,
        ErrorCode::UnknownTopicOrPartition,
    ]);
    let meta = producer
        .send(Record::new(TOPIC, "x"))
        .await
        .unwrap()
        .await
        .unwrap();
    assert_eq!(meta.offset, 0);
    let s = broker.state();
    assert_eq!(s.produce_requests, 3);
    assert_eq!(s.metadata_requests, 3, "one at connect, one per retry");
}

#[tokio::test]
async fn corrupt_message_is_not_retried() {
    let broker = FakeBroker::start(1).await;
    let producer = broker.producer().await;
    broker
        .state()
        .fail_next
        .push_back(ErrorCode::CorruptMessage);
    let result = producer.send(Record::new(TOPIC, "x")).await.unwrap().await;
    assert!(matches!(
        result,
        Err(ClientError::Broker(ErrorCode::CorruptMessage))
    ));
    assert_eq!(broker.state().produce_requests, 1);
}

#[tokio::test]
async fn gives_up_after_the_configured_retries() {
    let broker = FakeBroker::start(1).await;
    let producer = Producer::connect(ProducerConfig {
        retries: 2,
        ..broker.config()
    })
    .await
    .unwrap();
    broker
        .state()
        .fail_next
        .extend([ErrorCode::NotLeaderForPartition; 5]);
    let result = producer.send(Record::new(TOPIC, "x")).await.unwrap().await;
    assert!(matches!(
        result,
        Err(ClientError::Broker(ErrorCode::NotLeaderForPartition))
    ));
    assert_eq!(broker.state().produce_requests, 3, "first try + 2 retries");
}

#[tokio::test]
async fn lost_ack_is_resent_so_the_record_is_stored_at_least_once() {
    let broker = FakeBroker::start(1).await;
    let producer = broker.producer().await;
    broker.state().drop_after_append = 1;
    let meta = producer
        .send(Record::new(TOPIC, "dup"))
        .await
        .unwrap()
        .await
        .unwrap();
    // The first copy was appended but never acked; the resend is offset 1.
    assert_eq!(meta.offset, 1);
    assert_eq!(broker.values(0), ["dup", "dup"]);
}

#[tokio::test]
async fn record_over_the_message_limit_fails_without_sending() {
    let broker = FakeBroker::start(1).await;
    let producer = Producer::connect(ProducerConfig {
        max_message_bytes: 64,
        ..broker.config()
    })
    .await
    .unwrap();
    // 100 bytes of value plus the header is over 64; the whole message counts (D6).
    let result = producer
        .send(Record::new(TOPIC, vec![0u8; 100]))
        .await
        .unwrap()
        .await;
    assert!(matches!(
        result,
        Err(ClientError::RecordTooLarge { max: 64, .. })
    ));
    assert_eq!(broker.state().produce_requests, 0);

    // A record just under the limit still goes through.
    let ok = producer
        .send(Record::new(TOPIC, vec![0u8; 8]))
        .await
        .unwrap()
        .await;
    assert!(ok.is_ok(), "{ok:?}");
}

#[tokio::test]
async fn message_limit_is_capped_by_the_request_limit() {
    let broker = FakeBroker::start(1).await;
    let producer = Producer::connect(ProducerConfig {
        max_message_bytes: 1024 * 1024,
        max_request_bytes: 64,
        ..broker.config()
    })
    .await
    .unwrap();
    let result = producer
        .send(Record::new(TOPIC, vec![0u8; 100]))
        .await
        .unwrap()
        .await;
    assert!(matches!(
        result,
        Err(ClientError::RecordTooLarge { max: 64, .. })
    ));
}

#[tokio::test]
async fn dropping_the_producer_still_delivers_what_was_queued() {
    let broker = FakeBroker::start(1).await;
    let producer = Producer::connect(ProducerConfig {
        linger: Duration::from_secs(10),
        ..broker.config()
    })
    .await
    .unwrap();
    let records = (0..5).map(|i| Record::new(TOPIC, format!("{i}"))).collect();
    let deliveries = send_all(&producer, records).await;
    drop(producer);
    for delivery in deliveries {
        delivery.await.unwrap();
    }
    assert_eq!(broker.values(0), ["0", "1", "2", "3", "4"]);
}

#[tokio::test]
async fn flush_with_nothing_queued_returns() {
    let broker = FakeBroker::start(1).await;
    let producer = broker.producer().await;
    tokio::time::timeout(Duration::from_secs(1), producer.flush())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn clones_share_one_producer() {
    let broker = FakeBroker::start(1).await;
    let producer = broker.producer().await;
    let other = producer.clone();
    let a = producer.send(Record::new(TOPIC, "a")).await.unwrap();
    let b = other.send(Record::new(TOPIC, "b")).await.unwrap();
    assert_eq!(a.await.unwrap().offset, 0);
    assert_eq!(b.await.unwrap().offset, 1);
}

#[tokio::test]
async fn connect_fails_when_no_bootstrap_broker_answers() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    drop(listener);
    let result = Producer::connect(ProducerConfig {
        bootstrap: vec![addr],
        ..ProducerConfig::default()
    })
    .await;
    assert!(matches!(result, Err(ClientError::NoBrokerAvailable)));
}
