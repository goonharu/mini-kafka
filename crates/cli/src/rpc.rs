//! One request, one response, on a fresh connection.
//!
//! The CLI makes only a handful of calls per run, so it does not keep
//! connections. This is a private stand-in until the shared `conn.rs` in
//! `mk-client` is decided (client contract section 2).

use std::time::Duration;

use bytes::BytesMut;
use futures_util::{SinkExt, StreamExt};
use mk_protocol::{Request, Response, frame_codec};
use tokio::net::TcpStream;
use tokio_util::codec::Framed;

use crate::error::CliError;

/// The id of the only request sent on each connection.
const CORRELATION_ID: u32 = 1;

/// Sends `request` to the broker at `addr` and returns its response.
pub(crate) async fn call(
    addr: &str,
    client_id: &str,
    request: &Request,
    timeout: Duration,
) -> Result<Response, CliError> {
    tokio::time::timeout(timeout, call_inner(addr, client_id, request))
        .await
        .map_err(|_| CliError::Timeout)?
}

async fn call_inner(addr: &str, client_id: &str, request: &Request) -> Result<Response, CliError> {
    let stream = TcpStream::connect(addr).await?;
    let mut framed = Framed::new(stream, frame_codec());
    let mut payload = BytesMut::new();
    request.encode(CORRELATION_ID, client_id, &mut payload)?;
    framed.send(payload.freeze()).await?;
    let frame = framed.next().await.ok_or(CliError::ConnectionClosed)??;
    let (header, response) = Response::decode(request.api_key(), frame)?;
    if header.correlation_id != CORRELATION_ID {
        return Err(CliError::UnexpectedResponse);
    }
    Ok(response)
}

#[cfg(test)]
mod tests {
    use mk_protocol::{MetadataRequest, MetadataResponse};
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn round_trip_and_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            // First connection: answer. Second: accept and stay silent.
            let (stream, _) = listener.accept().await.unwrap();
            let mut framed = Framed::new(stream, frame_codec());
            let frame = framed.next().await.unwrap().unwrap();
            let (header, _) = Request::decode(frame).unwrap();
            let mut out = BytesMut::new();
            Response::Metadata(MetadataResponse::default())
                .encode(header.correlation_id, &mut out)
                .unwrap();
            framed.send(out.freeze()).await.unwrap();
            let (_silent, _) = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
        });
        let request = Request::Metadata(MetadataRequest::default());
        let response = call(&addr, "t", &request, Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(response, Response::Metadata(MetadataResponse::default()));
        assert!(matches!(
            call(&addr, "t", &request, Duration::from_millis(50)).await,
            Err(CliError::Timeout)
        ));
    }
}
