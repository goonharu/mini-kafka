//! Request dispatch: decodes each frame with `mk-protocol`, answers it, and
//! encodes the response with the request's `correlation_id` (D1).
//!
//! - **Metadata** (D10, D12): live brokers and placements from etcd at one
//!   revision; a partition's leader is its placed broker if that broker's
//!   key exists, else `-1`. Missing topics are left out.
//! - **CreateTopic** (D11): [`mk_protocol::CreateTopicRequest::validate`],
//!   then the placement transaction; errors 17, 36, 37, or -1 if etcd fails.
//! - **Produce** (D4, D8): ownership through [`Partitions`] (errors 3, 6),
//!   then `Log::append` on the blocking pool, awaited before answering, so
//!   the answer leaves only after the fsync, and the connection's next
//!   request is read only after this one is answered (per-connection order,
//!   D1). A bad message set is 2 with nothing appended, an oversized message
//!   10, a storage failure -1. An empty set appends nothing and answers 0
//!   with `base_offset` = the high watermark.
//! - **Fetch** (D5): ownership as for Produce; a negative `max_bytes`
//!   closes the connection (client bug), negative `max_wait_ms` and
//!   `min_bytes` count as 0. Reads from `offset` (cut at `max_bytes`, at
//!   least one whole message, capped to fit one frame) and long-polls on the
//!   log's notifier until the read holds `min_bytes` or `max_wait_ms` has
//!   passed. `offset` equal to the high watermark is the normal "nothing new
//!   yet" case and long-polls; only below the log start or above the high
//!   watermark is 1 (OFFSET_OUT_OF_RANGE).
//! - **ListOffsets**: `-2` the log start, `-1` the high watermark; any other
//!   `time` is -1 (no time index).
//! - An unknown `api_key` or `api_version`, or any undecodable request,
//!   closes the connection without an answer (D1).

use std::net::SocketAddr;

use std::time::Duration;

use bytes::BytesMut;
use mk_protocol::{
    BrokerMetadata, CreateTopicRequest, CreateTopicResponse, ErrorCode, FetchRequest,
    FetchResponse, ListOffsetsRequest, ListOffsetsResponse, MAX_FRAME_LEN, MetadataResponse,
    PartitionMetadata, ProduceRequest, ProduceResponse, Request, Response, TopicMetadata,
};
use mk_storage::{ReadSlice, StorageError};
use tokio::time::Instant;

use crate::cluster::{Cluster, MetadataView};
use crate::partitions::{Partitions, storage_error_code};
use crate::server::{Action, Handler};

/// Most message-set bytes one Fetch answer carries: what fits in one frame
/// (D1, 16 MiB) after the response's own fields (correlation id, error,
/// high watermark, set length).
pub const MAX_FETCH_BYTES: u32 = (MAX_FRAME_LEN - (FetchResponse::FRAME_PREFIX_LEN - 4)) as u32;

/// Answers requests for one broker. Shared by all connections.
#[derive(Debug, Clone)]
pub struct Dispatcher {
    cluster: Cluster,
    partitions: Partitions,
}

impl Dispatcher {
    /// A dispatcher reading and writing cluster state through `cluster` and
    /// serving this broker's `partitions`.
    pub fn new(cluster: Cluster, partitions: Partitions) -> Dispatcher {
        Dispatcher {
            cluster,
            partitions,
        }
    }

    /// Answers one decoded request. `None` means close the connection
    /// without answering: Metadata has no error field, so an etcd failure
    /// there cannot be reported in-band, and an empty answer would look like
    /// "topic does not exist".
    pub async fn respond(&self, request: Request) -> Option<Response> {
        match request {
            Request::Metadata(req) => match self.cluster.metadata(&req.topics).await {
                Ok(view) => Some(Response::Metadata(metadata_response(view))),
                Err(e) => {
                    tracing::warn!("metadata read from etcd failed: {e}");
                    None
                }
            },
            Request::CreateTopic(req) => Some(Response::CreateTopic(self.create_topic(req).await)),
            Request::Produce(req) => Some(Response::Produce(self.produce(req).await)),
            Request::Fetch(req) => self.fetch(req).await.map(Response::Fetch),
            Request::ListOffsets(req) => Some(Response::ListOffsets(self.list_offsets(req).await)),
        }
    }

    /// Produce: ownership check, then append (stamp, write, fsync, publish)
    /// on the blocking pool. Awaited here, so the answer is sent only after
    /// the fsync and before this connection's next request is read.
    async fn produce(&self, req: ProduceRequest) -> ProduceResponse {
        let ProduceRequest {
            topic,
            partition,
            mut message_set,
        } = req;
        let log = match self.partitions.log(&topic, partition).await {
            Ok(log) => log,
            Err(code) => return ProduceResponse::failed(code),
        };
        match tokio::task::spawn_blocking(move || log.append(&mut message_set)).await {
            Ok(Ok(info)) => ProduceResponse {
                error: ErrorCode::None,
                base_offset: info.base_offset,
            },
            Ok(Err(e)) => {
                match &e {
                    // The producer's fault: worth a line, not an alarm.
                    StorageError::CorruptMessage(_) | StorageError::MessageTooLarge { .. } => {
                        tracing::info!(%topic, partition, "produce rejected: {e}");
                    }
                    _ => tracing::warn!(%topic, partition, "produce failed: {e}"),
                }
                ProduceResponse::failed(storage_error_code(&e))
            }
            Err(e) => {
                tracing::error!(%topic, partition, "append task panicked: {e}");
                ProduceResponse::failed(ErrorCode::Unknown)
            }
        }
    }

    /// Fetch with long-poll (D5). `None` closes the connection (negative
    /// `max_bytes`).
    async fn fetch(&self, req: FetchRequest) -> Option<FetchResponse> {
        let Ok(max_bytes) = u32::try_from(req.max_bytes) else {
            tracing::warn!(topic = %req.topic, partition = req.partition, max_bytes = req.max_bytes,
                "closing connection: negative fetch max_bytes");
            return None;
        };
        let log = match self.partitions.log(&req.topic, req.partition).await {
            Ok(log) => log,
            Err(code) => return Some(FetchResponse::failed(code)),
        };
        let max_bytes = max_bytes.min(MAX_FETCH_BYTES);
        let wanted = min_bytes_wanted(req.min_bytes, max_bytes);
        let wait = Duration::from_millis(u64::try_from(req.max_wait_ms).unwrap_or(0));
        let deadline = Instant::now() + wait;

        let mut new_data = log.subscribe();
        loop {
            // Mark the current value seen *before* reading: an append that
            // lands after this read still wakes the wait below.
            new_data.borrow_and_update();
            let slice = match log.read(req.offset, max_bytes) {
                Ok(slice) => slice,
                Err(StorageError::OffsetOutOfRange { end, .. }) => {
                    return Some(FetchResponse {
                        error: ErrorCode::OffsetOutOfRange,
                        high_watermark: end,
                        message_set: bytes::Bytes::new(),
                    });
                }
                Err(e) => {
                    tracing::warn!(topic = %req.topic, partition = req.partition, "fetch read failed: {e}");
                    return Some(FetchResponse::failed(storage_error_code(&e)));
                }
            };
            if slice.len >= wanted || Instant::now() >= deadline {
                return Some(fetch_answer(&slice, &req));
            }
            match tokio::time::timeout_at(deadline, new_data.changed()).await {
                // New data or the deadline: read again (the loop answers at
                // the deadline with whatever is there).
                Ok(Ok(())) | Err(_) => {}
                // The log was dropped (broker shutting down): answer now.
                Ok(Err(_)) => return Some(fetch_answer(&slice, &req)),
            }
        }
    }

    /// ListOffsets: earliest (-2) is the log start, latest (-1) the high
    /// watermark. Any other `time` needs a time index we do not keep: -1.
    async fn list_offsets(&self, req: ListOffsetsRequest) -> ListOffsetsResponse {
        if req.time != ListOffsetsRequest::EARLIEST && req.time != ListOffsetsRequest::LATEST {
            return ListOffsetsResponse::failed(ErrorCode::Unknown);
        }
        let log = match self.partitions.log(&req.topic, req.partition).await {
            Ok(log) => log,
            Err(code) => return ListOffsetsResponse::failed(code),
        };
        let offset = if req.time == ListOffsetsRequest::EARLIEST {
            log.log_start_offset()
        } else {
            log.high_watermark()
        };
        ListOffsetsResponse {
            error: ErrorCode::None,
            offset,
        }
    }

    async fn create_topic(&self, req: CreateTopicRequest) -> CreateTopicResponse {
        if let Err(error) = req.validate() {
            tracing::info!(topic = %req.topic, partitions = req.partitions, ?error, "create topic rejected");
            return CreateTopicResponse { error };
        }
        let error = match self.cluster.create_topic(&req.topic, req.partitions).await {
            Ok(_) => ErrorCode::None,
            Err(e) => {
                tracing::info!(topic = %req.topic, "create topic failed: {e}");
                e.error_code()
            }
        };
        CreateTopicResponse { error }
    }
}

impl Handler for Dispatcher {
    async fn handle(&self, request: BytesMut, peer: SocketAddr) -> Action {
        let (header, request) = match Request::decode(request) {
            Ok(decoded) => decoded,
            Err(e) => {
                // D1: unknown api_key/version or malformed request.
                tracing::warn!(%peer, "closing connection, bad request: {e}");
                return Action::Close;
            }
        };
        let Some(response) = self.respond(request).await else {
            return Action::Close;
        };
        let mut out = BytesMut::new();
        match response.encode(header.correlation_id, &mut out) {
            Ok(()) => Action::Reply(out.freeze()),
            Err(e) => {
                tracing::warn!(%peer, "closing connection, cannot encode response: {e}");
                Action::Close
            }
        }
    }
}

/// How many bytes a fetch waits for: `min_bytes` (negative = 0), but no more
/// than a read can return. A read returns at most `max_bytes`, or the first
/// whole message if that is bigger (D5), so asking for more than
/// `max(max_bytes, 1)` would always wait out `max_wait_ms`.
pub fn min_bytes_wanted(min_bytes: i32, max_bytes: u32) -> u32 {
    u32::try_from(min_bytes).unwrap_or(0).min(max_bytes.max(1))
}

/// The answer for one read: the bytes (a `pread` copy until sendfile) and
/// the high watermark from the same snapshot.
fn fetch_answer(slice: &ReadSlice, req: &FetchRequest) -> FetchResponse {
    match slice.read_bytes() {
        Ok(message_set) => FetchResponse {
            error: ErrorCode::None,
            high_watermark: slice.high_watermark,
            message_set,
        },
        Err(e) => {
            tracing::warn!(topic = %req.topic, partition = req.partition, "fetch read failed: {e}");
            FetchResponse::failed(ErrorCode::Unknown)
        }
    }
}

/// Turns the etcd view into the wire answer (same order: brokers by id,
/// topics by name, partitions by id).
pub fn metadata_response(view: MetadataView) -> MetadataResponse {
    MetadataResponse {
        brokers: view
            .brokers
            .into_iter()
            .map(|b| BrokerMetadata {
                id: b.id,
                host: b.host,
                port: b.port,
            })
            .collect(),
        topics: view
            .topics
            .into_iter()
            .map(|t| TopicMetadata {
                name: t.name,
                partitions: t
                    .partitions
                    .into_iter()
                    .map(|p| PartitionMetadata {
                        id: p.id,
                        leader: p.leader,
                    })
                    .collect(),
            })
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use std::sync::Arc;

    use super::*;
    use crate::cluster::{BrokerInfo, PartitionInfo, TopicInfo};
    use bytes::Bytes;
    use etcd_client::{Client, ConnectOptions};
    use futures::{SinkExt, StreamExt};
    use mk_protocol::{
        ApiKey, FetchRequest, ListOffsetsRequest, Message, MetadataRequest, RequestHeader,
        decode_message_set, encode_message_set, frame_codec,
    };
    use mk_storage::{LogConfig, LogManager};

    /// A dispatcher whose etcd is unreachable (etcd-client connects lazily,
    /// so building it succeeds and every etcd call fails fast), with real
    /// partition logs in a temp dir. A log created in `logs` beforehand is
    /// "ours" without asking etcd (see `partitions`).
    struct Offline {
        d: Dispatcher,
        logs: Arc<LogManager>,
        _dir: tempfile::TempDir,
    }

    async fn offline() -> Offline {
        let options = ConnectOptions::new()
            .with_connect_timeout(Duration::from_millis(200))
            .with_timeout(Duration::from_millis(200));
        let client = Client::connect(["127.0.0.1:1"], Some(options))
            .await
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let logs = Arc::new(LogManager::open(dir.path(), LogConfig::default()).unwrap());
        let cluster = Cluster::with_root(client, "/mk-unit/");
        let partitions = Partitions::new(1, cluster.clone(), Arc::clone(&logs));
        Offline {
            d: Dispatcher::new(cluster, partitions),
            logs,
            _dir: dir,
        }
    }

    /// A message set as a producer sends it (offsets 0, magic 1).
    fn set(values: &[&[u8]]) -> BytesMut {
        let messages: Vec<Message> = values
            .iter()
            .map(|v| Message {
                offset: 0,
                timestamp: 1_765_000_000_000,
                key: None,
                value: Some(Bytes::copy_from_slice(v)),
            })
            .collect();
        let mut buf = BytesMut::new();
        encode_message_set(&mut buf, &messages).unwrap();
        buf
    }

    fn produce(topic: &str, partition: i32, message_set: BytesMut) -> Request {
        ProduceRequest {
            topic: topic.into(),
            partition,
            message_set,
        }
        .into()
    }

    async fn produce_answer(d: &Dispatcher, request: Request) -> ProduceResponse {
        let Response::Produce(r) = call(d, 7, request).await else {
            panic!("wrong response type")
        };
        r
    }

    fn peer() -> SocketAddr {
        "127.0.0.1:5555".parse().unwrap()
    }

    fn frame(correlation_id: u32, request: Request) -> BytesMut {
        let mut buf = BytesMut::new();
        request.encode(correlation_id, "test", &mut buf).unwrap();
        buf
    }

    async fn call(d: &Dispatcher, correlation_id: u32, request: Request) -> Response {
        let api = request.api_key();
        let Action::Reply(bytes) = d.handle(frame(correlation_id, request), peer()).await else {
            panic!("connection closed instead of an answer")
        };
        let (header, response) = Response::decode(api, bytes).unwrap();
        assert_eq!(header.correlation_id, correlation_id);
        response
    }

    #[tokio::test]
    async fn produce_appends_to_an_owned_log() {
        let t = offline().await;
        let log = t.logs.get_or_create("chat", 0).unwrap();
        let r = produce_answer(&t.d, produce("chat", 0, set(&[b"a", b"b"]))).await;
        assert_eq!((r.error, r.base_offset), (ErrorCode::None, 0));
        let r = produce_answer(&t.d, produce("chat", 0, set(&[b"c"]))).await;
        assert_eq!((r.error, r.base_offset), (ErrorCode::None, 2));
        // Answered means appended, fsynced and published.
        assert_eq!(log.high_watermark(), 3);
        let stored = log.read(0, u32::MAX).unwrap().read_bytes().unwrap();
        let offsets: Vec<i64> = decode_message_set(stored)
            .unwrap()
            .iter()
            .map(|m| m.offset)
            .collect();
        assert_eq!(offsets, [0, 1, 2]);
    }

    #[tokio::test]
    async fn produce_rejects_bad_sets_and_appends_nothing() {
        let t = offline().await;
        let log = t.logs.get_or_create("chat", 0).unwrap();
        produce_answer(&t.d, produce("chat", 0, set(&[b"ok"]))).await;

        // Bad CRC in the second message: 2, nothing appended.
        let mut bad = set(&[b"x", b"y"]);
        let last = bad.len() - 1;
        bad[last] ^= 1;
        let r = produce_answer(&t.d, produce("chat", 0, bad)).await;
        assert_eq!((r.error, r.base_offset), (ErrorCode::CorruptMessage, -1));

        // One message above max_message_bytes (1 MiB, D6): 10.
        let big = vec![0u8; 1024 * 1024];
        let r = produce_answer(&t.d, produce("chat", 0, set(&[&big]))).await;
        assert_eq!(r.error, ErrorCode::MessageTooLarge);
        assert_eq!(log.high_watermark(), 1);

        // Empty set: 0, base_offset = high watermark, nothing written.
        let r = produce_answer(&t.d, produce("chat", 0, BytesMut::new())).await;
        assert_eq!((r.error, r.base_offset), (ErrorCode::None, 1));
        assert_eq!(log.high_watermark(), 1);
    }

    #[tokio::test]
    async fn produce_to_impossible_partitions_is_3_without_etcd() {
        // etcd is down, so an etcd read would answer -1, not 3.
        let t = offline().await;
        for (topic, partition) in [("Chat", 0), ("chat", -1), ("", 0), ("a/b", 0)] {
            let r = produce_answer(&t.d, produce(topic, partition, set(&[b"x"]))).await;
            assert_eq!(
                r.error,
                ErrorCode::UnknownTopicOrPartition,
                "{topic} {partition}"
            );
        }
    }

    #[tokio::test]
    async fn produce_answers_unknown_when_etcd_is_down() {
        let t = offline().await;
        let r = produce_answer(&t.d, produce("chat", 5, set(&[b"x"]))).await;
        assert_eq!((r.error, r.base_offset), (ErrorCode::Unknown, -1));
        assert!(
            t.logs.get("chat", 5).is_none(),
            "created a log it does not own"
        );
    }

    /// Pipelined Produces on one connection: each is answered in request
    /// order, and each append finished before the next request was handled.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn pipelined_produces_answer_in_order() {
        let t = offline().await;
        let log = t.logs.get_or_create("chat", 0).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stop_rx) = tokio::sync::watch::channel(false);
        let server = tokio::spawn(crate::server::serve(listener, Arc::new(t.d), stop_rx));

        let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut conn = tokio_util::codec::Framed::new(stream, frame_codec());
        const N: u32 = 20;
        for i in 0..N {
            // Sizes vary so appends take different times.
            let value = vec![b'v'; 1 + (i as usize * 997) % 5000];
            let messages = set(&[&value, b"second"]);
            conn.feed(frame(i, produce("chat", 0, messages)).freeze())
                .await
                .unwrap();
        }
        SinkExt::<Bytes>::flush(&mut conn).await.unwrap();
        for i in 0..N {
            let bytes = conn.next().await.unwrap().unwrap().freeze();
            let (header, response) = Response::decode(ApiKey::Produce, bytes).unwrap();
            assert_eq!(header.correlation_id, i);
            let Response::Produce(r) = response else {
                panic!("wrong response type")
            };
            assert_eq!(
                (r.error, r.base_offset),
                (ErrorCode::None, 2 * i64::from(i))
            );
        }
        assert_eq!(log.high_watermark(), 2 * i64::from(N));
        stop.send(true).unwrap();
        drop(conn);
        server.await.unwrap();
    }

    fn fetch_req(offset: i64, max_bytes: i32, max_wait_ms: i32, min_bytes: i32) -> FetchRequest {
        FetchRequest {
            topic: "chat".into(),
            partition: 0,
            offset,
            max_bytes,
            max_wait_ms,
            min_bytes,
        }
    }

    async fn fetch_answer_of(d: &Dispatcher, req: FetchRequest) -> FetchResponse {
        let Response::Fetch(r) = call(d, 2, req.into()).await else {
            panic!("wrong response type")
        };
        r
    }

    /// (offset, value) of every whole message in a fetched set.
    fn messages(r: &FetchResponse) -> Vec<(i64, Vec<u8>)> {
        decode_message_set(r.message_set.clone())
            .unwrap()
            .into_iter()
            .map(|m| (m.offset, m.value.unwrap().to_vec()))
            .collect()
    }

    /// Size of one produced message holding `value`.
    fn msg_len(value: &[u8]) -> usize {
        set(&[value]).len()
    }

    #[tokio::test]
    async fn fetch_reads_from_any_offset() {
        let t = offline().await;
        t.logs.get_or_create("chat", 0).unwrap();
        produce_answer(&t.d, produce("chat", 0, set(&[b"a", b"b", b"c"]))).await;
        let r = fetch_answer_of(&t.d, fetch_req(1, 1 << 20, 0, 1)).await;
        assert_eq!((r.error, r.high_watermark), (ErrorCode::None, 3));
        assert_eq!(messages(&r), [(1, b"b".to_vec()), (2, b"c".to_vec())]);
    }

    /// The boundary: offset == high watermark is "nothing new yet" (error 0,
    /// empty, after the long-poll); one past it, or below the log start, is 1.
    #[tokio::test]
    async fn fetch_offset_range_boundary() {
        let t = offline().await;
        t.logs.get_or_create("chat", 0).unwrap();
        produce_answer(&t.d, produce("chat", 0, set(&[b"a", b"b"]))).await;

        let started = std::time::Instant::now();
        let r = fetch_answer_of(&t.d, fetch_req(2, 1024, 100, 1)).await;
        assert!(
            started.elapsed() >= Duration::from_millis(100),
            "did not long-poll"
        );
        assert_eq!((r.error, r.high_watermark), (ErrorCode::None, 2));
        assert!(r.message_set.is_empty());

        for offset in [3, -1] {
            let r = fetch_answer_of(&t.d, fetch_req(offset, 1024, 100, 1)).await;
            assert_eq!(r.error, ErrorCode::OffsetOutOfRange, "offset {offset}");
            assert_eq!(r.high_watermark, 2, "offset {offset}");
            assert!(r.message_set.is_empty());
        }
        // The log start (0) itself is in range.
        let r = fetch_answer_of(&t.d, fetch_req(0, 1024, 0, 1)).await;
        assert_eq!(messages(&r).len(), 2);
    }

    #[tokio::test]
    async fn long_poll_wakes_on_produce() {
        let t = offline().await;
        t.logs.get_or_create("chat", 0).unwrap();
        let d = Arc::new(t.d);
        let waiter = {
            let d = Arc::clone(&d);
            tokio::spawn(async move { fetch_answer_of(&d, fetch_req(0, 1024, 10_000, 1)).await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiter.is_finished(), "answered before any data");
        let started = std::time::Instant::now();
        produce_answer(&d, produce("chat", 0, set(&[b"hi"]))).await;
        let r = tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .expect("long-poll not woken by produce")
            .unwrap();
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(messages(&r), [(0, b"hi".to_vec())]);
        assert_eq!(r.high_watermark, 1);
    }

    #[tokio::test]
    async fn min_bytes_waits_for_enough_data_or_the_deadline() {
        let t = offline().await;
        t.logs.get_or_create("chat", 0).unwrap();
        let d = Arc::new(t.d);
        produce_answer(&d, produce("chat", 0, set(&[b"one"]))).await;
        let two = (msg_len(b"one") + msg_len(b"two")) as i32;

        // Enough data arrives before the deadline: answered with both.
        let waiter = {
            let d = Arc::clone(&d);
            tokio::spawn(async move { fetch_answer_of(&d, fetch_req(0, 1024, 10_000, two)).await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiter.is_finished(), "answered below min_bytes");
        produce_answer(&d, produce("chat", 0, set(&[b"two"]))).await;
        let r = tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(messages(&r).len(), 2);

        // Not enough by the deadline: answered with what there is.
        let started = std::time::Instant::now();
        let r = fetch_answer_of(&d, fetch_req(0, 1 << 20, 100, 1 << 20)).await;
        assert!(started.elapsed() >= Duration::from_millis(100));
        assert_eq!(messages(&r).len(), 2);
    }

    #[tokio::test]
    async fn negative_max_bytes_closes_negative_wait_and_min_are_zero() {
        let t = offline().await;
        t.logs.get_or_create("chat", 0).unwrap();
        let req = Request::Fetch(fetch_req(0, -1, 0, 1));
        assert_eq!(t.d.handle(frame(1, req), peer()).await, Action::Close);

        // At the high watermark with min_bytes and max_wait < 0: no wait.
        let started = std::time::Instant::now();
        let r = fetch_answer_of(&t.d, fetch_req(0, 1024, -5, -1)).await;
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!((r.error, r.high_watermark), (ErrorCode::None, 0));
        assert!(r.message_set.is_empty());
    }

    #[tokio::test]
    async fn max_bytes_cuts_but_returns_at_least_one_whole_message() {
        let t = offline().await;
        t.logs.get_or_create("chat", 0).unwrap();
        produce_answer(&t.d, produce("chat", 0, set(&[b"aaaa", b"bbbb"]))).await;
        // max_bytes 0: still the whole first message (D5, KIP-74).
        let r = fetch_answer_of(&t.d, fetch_req(0, 0, 0, 1)).await;
        assert_eq!(r.message_set.len(), msg_len(b"aaaa"));
        assert_eq!(messages(&r), [(0, b"aaaa".to_vec())]);
        // Cut mid-message: the client drops the partial tail.
        let cut = msg_len(b"aaaa") + 5;
        let r = fetch_answer_of(&t.d, fetch_req(0, cut as i32, 0, 1)).await;
        assert_eq!(r.message_set.len(), cut);
        assert_eq!(messages(&r).len(), 1);
    }

    /// A huge max_bytes over more than 16 MiB of log still fits one frame.
    #[tokio::test]
    async fn fetch_answer_fits_one_frame() {
        assert_eq!(
            MAX_FETCH_BYTES as usize + FetchResponse::FRAME_PREFIX_LEN - 4,
            MAX_FRAME_LEN
        );
        let t = offline().await;
        t.logs.get_or_create("chat", 0).unwrap();
        let value = vec![7u8; 1_000_000];
        for _ in 0..17 {
            let r = produce_answer(&t.d, produce("chat", 0, set(&[&value]))).await;
            assert_eq!(r.error, ErrorCode::None);
        }
        let req = Request::Fetch(fetch_req(0, i32::MAX, 0, 1));
        let Action::Reply(bytes) = t.d.handle(frame(3, req), peer()).await else {
            panic!("closed instead of answering")
        };
        assert!(bytes.len() <= MAX_FRAME_LEN);
        let (_, response) = Response::decode(ApiKey::Fetch, bytes).unwrap();
        let Response::Fetch(r) = response else {
            panic!("wrong response type")
        };
        assert_eq!(r.message_set.len(), MAX_FETCH_BYTES as usize);
        assert_eq!(messages(&r).len(), 16); // 17th is the cut tail
    }

    #[tokio::test]
    async fn fetch_and_list_offsets_check_ownership_too() {
        let t = offline().await;
        let mut req = fetch_req(0, 1024, 0, 1);
        req.topic = "Bad".into();
        assert_eq!(
            fetch_answer_of(&t.d, req).await.error,
            ErrorCode::UnknownTopicOrPartition
        );
        let list = ListOffsetsRequest {
            topic: "chat".into(),
            partition: -1,
            time: ListOffsetsRequest::LATEST,
        };
        let Response::ListOffsets(r) = call(&t.d, 3, list.into()).await else {
            panic!("wrong response type")
        };
        assert_eq!(
            (r.error, r.offset),
            (ErrorCode::UnknownTopicOrPartition, -1)
        );
    }

    #[test]
    fn min_bytes_wanted_rules() {
        assert_eq!(min_bytes_wanted(-3, 100), 0);
        assert_eq!(min_bytes_wanted(0, 100), 0);
        assert_eq!(min_bytes_wanted(50, 100), 50);
        assert_eq!(min_bytes_wanted(500, 100), 100); // never more than a read returns
        assert_eq!(min_bytes_wanted(5, 0), 1); // max_bytes 0 still returns a message
    }

    #[tokio::test]
    async fn list_offsets_earliest_and_latest() {
        let t = offline().await;
        t.logs.get_or_create("chat", 0).unwrap();
        let list = |time| -> Request {
            ListOffsetsRequest {
                topic: "chat".into(),
                partition: 0,
                time,
            }
            .into()
        };
        let ask = |time| {
            let d = &t.d;
            let req = list(time);
            async move {
                let Response::ListOffsets(r) = call(d, 3, req).await else {
                    panic!("wrong response type")
                };
                (r.error, r.offset)
            }
        };
        assert_eq!(
            ask(ListOffsetsRequest::EARLIEST).await,
            (ErrorCode::None, 0)
        );
        assert_eq!(ask(ListOffsetsRequest::LATEST).await, (ErrorCode::None, 0));
        produce_answer(&t.d, produce("chat", 0, set(&[b"a", b"b", b"c"]))).await;
        assert_eq!(
            ask(ListOffsetsRequest::EARLIEST).await,
            (ErrorCode::None, 0)
        );
        assert_eq!(ask(ListOffsetsRequest::LATEST).await, (ErrorCode::None, 3));
        // A real timestamp needs a time index: -1.
        assert_eq!(ask(1_765_000_000_000).await, (ErrorCode::Unknown, -1));
    }

    #[tokio::test]
    async fn create_topic_validates_before_etcd() {
        let t = offline().await;
        let d = &t.d;
        for (topic, partitions, code) in [("Chat", 1, 17), ("chat", 0, 37), ("chat", 129, 37)] {
            let req = CreateTopicRequest {
                topic: topic.into(),
                partitions,
            };
            let Response::CreateTopic(r) = call(d, 9, Request::CreateTopic(req)).await else {
                panic!("wrong response type")
            };
            assert_eq!(r.error.code(), code, "{topic} {partitions}");
        }
    }

    #[tokio::test]
    async fn create_topic_reports_etcd_failure_as_unknown() {
        let t = offline().await;
        let d = &t.d;
        let req = CreateTopicRequest {
            topic: "chat".into(),
            partitions: 3,
        };
        let Response::CreateTopic(r) = call(d, 4, Request::CreateTopic(req)).await else {
            panic!("wrong response type")
        };
        assert_eq!(r.error, ErrorCode::Unknown);
    }

    #[tokio::test]
    async fn metadata_closes_when_etcd_fails() {
        let t = offline().await;
        let d = &t.d;
        let req = Request::Metadata(MetadataRequest { topics: Vec::new() });
        assert_eq!(d.handle(frame(5, req), peer()).await, Action::Close);
    }

    #[tokio::test]
    async fn unknown_version_or_key_or_garbage_closes() {
        let t = offline().await;
        let d = &t.d;
        // Metadata v1.
        let mut v1 = BytesMut::new();
        RequestHeader {
            api_key: ApiKey::Metadata,
            api_version: 1,
            correlation_id: 1,
            client_id: "t".into(),
        }
        .encode(&mut v1)
        .unwrap();
        v1.extend_from_slice(&0i32.to_be_bytes());
        assert_eq!(d.handle(v1, peer()).await, Action::Close);
        // api_key 42.
        let unknown = BytesMut::from(&[0u8, 42, 0, 0, 0, 0, 0, 1, 0, 0][..]);
        assert_eq!(d.handle(unknown, peer()).await, Action::Close);
        // Truncated header.
        assert_eq!(
            d.handle(BytesMut::from(&[0u8, 3][..]), peer()).await,
            Action::Close
        );
    }

    #[test]
    fn metadata_view_maps_field_for_field() {
        let view = MetadataView {
            revision: 7,
            brokers: vec![BrokerInfo {
                id: 1,
                host: "broker1".into(),
                port: 9092,
            }],
            topics: vec![TopicInfo {
                name: "chat".into(),
                partitions: vec![
                    PartitionInfo { id: 0, leader: 1 },
                    PartitionInfo { id: 1, leader: -1 },
                ],
            }],
        };
        let resp = metadata_response(view);
        assert_eq!(
            resp.brokers,
            [BrokerMetadata {
                id: 1,
                host: "broker1".into(),
                port: 9092
            }]
        );
        assert_eq!(resp.topics[0].name, "chat");
        assert_eq!(resp.topics[0].partitions[0].leader(), Some(1));
        assert_eq!(resp.topics[0].partitions[1].leader(), None);
        assert_eq!(resp.leader_of("chat", 0).map(|b| b.port), Some(9092));
    }
}
