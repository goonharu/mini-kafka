//! One framed TCP connection to one broker (D7, client contract section 2).
//!
//! One request in flight at a time; callers add their own timeout (a
//! producer wants seconds, a long-poll fetch more than its `max_wait_ms`).
//! Producer and consumer never share a connection, and the consumer opens
//! one per partition it fetches (D5).

use bytes::BytesMut;
use futures_util::{SinkExt, StreamExt};
use mk_protocol::{Request, Response, frame_codec};
use tokio::net::TcpStream;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use crate::error::{ClientError, Result};

/// A connection that sends one request and reads its response at a time.
#[derive(Debug)]
pub struct Connection {
    framed: Framed<TcpStream, LengthDelimitedCodec>,
    client_id: String,
    next_correlation_id: u32,
}

impl Connection {
    /// Opens a TCP connection to `addr` (`host:port`).
    /// `client_id` goes into every request header.
    pub async fn connect(addr: &str, client_id: &str) -> Result<Self> {
        let stream = TcpStream::connect(addr).await?;
        // Small requests should leave at once, not wait for Nagle.
        stream.set_nodelay(true)?;
        Ok(Self {
            framed: Framed::new(stream, frame_codec()),
            client_id: client_id.to_owned(),
            next_correlation_id: 0,
        })
    }

    /// Sends `request` and returns its response, checking the correlation
    /// id. After any error the connection's state is unknown: drop it.
    pub async fn call(&mut self, request: &Request) -> Result<Response> {
        let id = self.next_correlation_id;
        self.next_correlation_id = id.wrapping_add(1);

        let mut payload = BytesMut::new();
        request.encode(id, &self.client_id, &mut payload)?;
        self.framed.send(payload.freeze()).await?;

        let frame = self
            .framed
            .next()
            .await
            .ok_or(ClientError::ConnectionClosed)??;
        let (header, response) = Response::decode(request.api_key(), frame)?;
        if header.correlation_id != id {
            return Err(ClientError::CorrelationMismatch {
                expected: id,
                got: header.correlation_id,
            });
        }
        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use mk_protocol::{MetadataRequest, MetadataResponse};
    use tokio::net::TcpListener;

    use super::*;

    /// A one-connection server that answers every request with an empty
    /// Metadata response, using `correlation_id + skew` as the id.
    async fn server(skew: u32) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut framed = Framed::new(stream, frame_codec());
            while let Some(Ok(frame)) = framed.next().await {
                let (header, _) = Request::decode(frame).unwrap();
                let mut out = BytesMut::new();
                Response::Metadata(MetadataResponse::default())
                    .encode(header.correlation_id + skew, &mut out)
                    .unwrap();
                framed.send(out.freeze()).await.unwrap();
            }
        });
        addr
    }

    fn metadata_request() -> Request {
        MetadataRequest::default().into()
    }

    #[tokio::test]
    async fn call_round_trips_and_ids_advance() {
        let addr = server(0).await;
        let mut conn = Connection::connect(&addr, "test").await.unwrap();
        for _ in 0..3 {
            let resp = conn.call(&metadata_request()).await.unwrap();
            assert_eq!(resp, Response::Metadata(MetadataResponse::default()));
        }
        assert_eq!(conn.next_correlation_id, 3);
    }

    #[tokio::test]
    async fn wrong_correlation_id_is_an_error() {
        let addr = server(1).await;
        let mut conn = Connection::connect(&addr, "test").await.unwrap();
        assert!(matches!(
            conn.call(&metadata_request()).await,
            Err(ClientError::CorrelationMismatch {
                expected: 0,
                got: 1
            })
        ));
    }

    #[tokio::test]
    async fn closed_connection_is_reported() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            drop(stream);
        });
        let mut conn = Connection::connect(&addr, "test").await.unwrap();
        let err = conn.call(&metadata_request()).await.unwrap_err();
        assert!(err.is_retriable(), "{err:?}");
    }

    #[tokio::test]
    async fn connect_to_closed_port_fails() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        drop(listener);
        assert!(matches!(
            Connection::connect(&addr, "test").await,
            Err(ClientError::Io(_))
        ));
    }
}
