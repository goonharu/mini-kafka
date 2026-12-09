//! Request dispatch: decodes each frame with `mk-protocol`, answers it, and
//! encodes the response with the request's `correlation_id` (D1).
//!
//! - **Metadata** (D10, D12): live brokers and placements from etcd at one
//!   revision; a partition's leader is its placed broker if that broker's
//!   key exists, else `-1`. Missing topics are left out.
//! - **CreateTopic** (D11): [`mk_protocol::CreateTopicRequest::validate`],
//!   then the placement transaction; errors 17, 36, 37, or -1 if etcd fails.
//! - **Produce, Fetch, ListOffsets**: answered with [`NOT_READY`] until
//!   `mk-storage` is on `main`.
//! - An unknown `api_key` or `api_version`, or any undecodable request,
//!   closes the connection without an answer (D1).

use std::net::SocketAddr;

use bytes::BytesMut;
use mk_protocol::{
    BrokerMetadata, CreateTopicRequest, CreateTopicResponse, ErrorCode, FetchResponse,
    ListOffsetsResponse, MetadataResponse, PartitionMetadata, ProduceResponse, Request, Response,
    TopicMetadata,
};

use crate::cluster::{Cluster, MetadataView};
use crate::server::{Action, Handler};

/// The error code Produce, Fetch and ListOffsets answer with until storage
/// is wired in. The protocol has no "not ready" code, so this is `-1`
/// (UNKNOWN): unlike 3 or 6 it does not send clients into a metadata-refresh
/// retry loop.
// TODO(storage): remove once Produce/Fetch/ListOffsets run on mk-storage.
pub const NOT_READY: ErrorCode = ErrorCode::Unknown;

/// Answers requests for one broker. Shared by all connections.
#[derive(Debug, Clone)]
pub struct Dispatcher {
    cluster: Cluster,
}

impl Dispatcher {
    /// A dispatcher reading and writing cluster state through `cluster`.
    pub fn new(cluster: Cluster) -> Dispatcher {
        Dispatcher { cluster }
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
            // TODO(storage): serve these from mk-storage.
            Request::Produce(_) => Some(Response::Produce(ProduceResponse::failed(NOT_READY))),
            Request::Fetch(_) => Some(Response::Fetch(FetchResponse::failed(NOT_READY))),
            Request::ListOffsets(_) => Some(Response::ListOffsets(ListOffsetsResponse::failed(
                NOT_READY,
            ))),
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

    use super::*;
    use crate::cluster::{BrokerInfo, PartitionInfo, TopicInfo};
    use etcd_client::{Client, ConnectOptions};
    use mk_protocol::{
        ApiKey, FetchRequest, ListOffsetsRequest, MetadataRequest, ProduceRequest, RequestHeader,
    };

    /// A dispatcher whose etcd is unreachable: etcd-client connects lazily,
    /// so building it succeeds and every etcd call fails fast.
    async fn offline() -> Dispatcher {
        let options = ConnectOptions::new()
            .with_connect_timeout(Duration::from_millis(200))
            .with_timeout(Duration::from_millis(200));
        let client = Client::connect(["127.0.0.1:1"], Some(options))
            .await
            .unwrap();
        Dispatcher::new(Cluster::with_root(client, "/mk-unit/"))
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
    async fn storage_apis_answer_not_ready() {
        let d = offline().await;
        let produce = ProduceRequest {
            topic: "chat".into(),
            partition: 0,
            message_set: BytesMut::new(),
        };
        let Response::Produce(r) = call(&d, 1, produce.into()).await else {
            panic!("wrong response type")
        };
        assert_eq!(r.error.code(), -1);

        let fetch = FetchRequest {
            topic: "chat".into(),
            partition: 0,
            offset: 0,
            max_bytes: 1024,
            max_wait_ms: 0,
            min_bytes: 1,
        };
        let Response::Fetch(r) = call(&d, 2, fetch.into()).await else {
            panic!("wrong response type")
        };
        assert_eq!(r.error, NOT_READY);
        assert!(r.message_set.is_empty());

        let list = ListOffsetsRequest {
            topic: "chat".into(),
            partition: 0,
            time: ListOffsetsRequest::LATEST,
        };
        let Response::ListOffsets(r) = call(&d, 3, list.into()).await else {
            panic!("wrong response type")
        };
        assert_eq!(r.error, NOT_READY);
        assert!(!NOT_READY.needs_metadata_refresh());
    }

    #[tokio::test]
    async fn create_topic_validates_before_etcd() {
        let d = offline().await;
        for (topic, partitions, code) in [("Chat", 1, 17), ("chat", 0, 37), ("chat", 129, 37)] {
            let req = CreateTopicRequest {
                topic: topic.into(),
                partitions,
            };
            let Response::CreateTopic(r) = call(&d, 9, Request::CreateTopic(req)).await else {
                panic!("wrong response type")
            };
            assert_eq!(r.error.code(), code, "{topic} {partitions}");
        }
    }

    #[tokio::test]
    async fn create_topic_reports_etcd_failure_as_unknown() {
        let d = offline().await;
        let req = CreateTopicRequest {
            topic: "chat".into(),
            partitions: 3,
        };
        let Response::CreateTopic(r) = call(&d, 4, Request::CreateTopic(req)).await else {
            panic!("wrong response type")
        };
        assert_eq!(r.error, ErrorCode::Unknown);
    }

    #[tokio::test]
    async fn metadata_closes_when_etcd_fails() {
        let d = offline().await;
        let req = Request::Metadata(MetadataRequest { topics: Vec::new() });
        assert_eq!(d.handle(frame(5, req), peer()).await, Action::Close);
    }

    #[tokio::test]
    async fn unknown_version_or_key_or_garbage_closes() {
        let d = offline().await;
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
