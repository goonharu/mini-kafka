//! TCP server: accept loop, D1 framing, one task per connection.
//!
//! Each connection reads one frame, hands its payload to the [`Handler`],
//! writes the answer, and only then reads the next frame. Answers therefore
//! leave in request order (D1) without any reordering buffer; a client that
//! pipelines simply waits. A long-poll Fetch holds only its own connection
//! (D5: fetches use their own connection).
//!
//! Framing: `u32` big-endian length counting the payload only, payload at
//! most 16 MiB. A bigger frame is a protocol error: the connection closes.

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

/// Largest frame payload: 16 MiB (D1). Same value as
/// `mk_protocol::MAX_FRAME_LEN` on #4; switch to that once it merges.
pub const MAX_FRAME_LEN: usize = 16 * 1024 * 1024;

/// The D1 frame codec. Same settings as `mk_protocol::frame_codec()` on #4;
/// switch to that once it merges.
pub fn frame_codec() -> LengthDelimitedCodec {
    LengthDelimitedCodec::builder()
        .big_endian()
        .length_field_length(4)
        .length_adjustment(0)
        .max_frame_length(MAX_FRAME_LEN)
        .new_codec()
}

/// What to do after one request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// Send this payload back as one frame, then read the next request.
    Reply(Bytes),
    /// Close the connection without answering (D1: unknown API version,
    /// undecodable request).
    Close,
}

/// Turns one request payload into an [`Action`]. Shared by all connections.
pub trait Handler: Send + Sync + 'static {
    /// Handles one request frame payload (header and body, no length prefix).
    fn handle(&self, request: Bytes, peer: SocketAddr) -> impl Future<Output = Action> + Send;
}

/// Placeholder dispatch until the protocol codec (#4) is on `main`: closes
/// every connection after its first request.
#[derive(Debug, Default, Clone, Copy)]
pub struct StubHandler;

impl Handler for StubHandler {
    async fn handle(&self, request: Bytes, peer: SocketAddr) -> Action {
        tracing::warn!(
            %peer,
            bytes = request.len(),
            "request dispatch not implemented yet (waits for the protocol codec, #4); closing"
        );
        Action::Close
    }
}

/// Accepts connections on `listener` until `shutdown` turns `true`, serving
/// each on its own task with `handler`.
///
/// On shutdown it stops accepting, lets each connection finish the request
/// it is handling, closes idle connections, and returns once all have ended.
pub async fn serve<H: Handler>(
    listener: TcpListener,
    handler: Arc<H>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, peer)) => {
                    connections.spawn(connection(stream, peer, Arc::clone(&handler), shutdown.clone()));
                }
                Err(e) => {
                    // Usually out of file descriptors: back off instead of spinning.
                    tracing::warn!("accept failed: {e}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            },
            // Reap finished connection tasks so the set does not grow.
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
            _ = shutdown.changed() => break,
        }
        if *shutdown.borrow() {
            break;
        }
    }
    drop(listener);
    while connections.join_next().await.is_some() {}
}

async fn connection<H: Handler>(
    stream: TcpStream,
    peer: SocketAddr,
    handler: Arc<H>,
    mut shutdown: watch::Receiver<bool>,
) {
    // Small request/answer frames: send at once rather than batching (Nagle).
    if let Err(e) = stream.set_nodelay(true) {
        tracing::debug!(%peer, "set_nodelay failed: {e}");
    }
    tracing::debug!(%peer, "connection opened");
    let mut frames = Framed::new(stream, frame_codec());
    loop {
        let request = tokio::select! {
            next = frames.next() => next,
            _ = shutdown.changed() => break,
        };
        let request = match request {
            Some(Ok(frame)) => frame.freeze(),
            None => break,
            Some(Err(e)) => {
                // Oversized frame or I/O error: protocol error, close (D1).
                tracing::warn!(%peer, "closing connection: {e}");
                break;
            }
        };
        match handler.handle(request, peer).await {
            Action::Reply(answer) => {
                if let Err(e) = frames.send(answer).await {
                    tracing::warn!(%peer, "closing connection, write failed: {e}");
                    break;
                }
            }
            Action::Close => break,
        }
    }
    tracing::debug!(%peer, "connection closed");
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Echoes the request; a first byte `n` makes it sleep `n` ms first, so
    /// later requests would finish first if answers were not in order.
    struct Echo;

    impl Handler for Echo {
        async fn handle(&self, request: Bytes, _peer: SocketAddr) -> Action {
            if request.as_ref() == b"close" {
                return Action::Close;
            }
            let delay = request.first().copied().unwrap_or(0);
            tokio::time::sleep(Duration::from_millis(u64::from(delay))).await;
            Action::Reply(request)
        }
    }

    async fn start<H: Handler>(
        handler: H,
    ) -> (SocketAddr, watch::Sender<bool>, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stop_rx) = watch::channel(false);
        let task = tokio::spawn(serve(listener, Arc::new(handler), stop_rx));
        (addr, stop, task)
    }

    fn frame(payload: &[u8]) -> Vec<u8> {
        let mut out = (payload.len() as u32).to_be_bytes().to_vec();
        out.extend_from_slice(payload);
        out
    }

    async fn read_frame(stream: &mut TcpStream) -> Vec<u8> {
        let mut len = [0u8; 4];
        stream.read_exact(&mut len).await.unwrap();
        let mut payload = vec![0; u32::from_be_bytes(len) as usize];
        stream.read_exact(&mut payload).await.unwrap();
        payload
    }

    /// `true` once the peer has closed the connection.
    async fn closed(stream: &mut TcpStream) -> bool {
        let mut buf = [0u8; 1];
        matches!(
            tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf)).await,
            Ok(Ok(0)) | Ok(Err(_))
        )
    }

    #[test]
    fn codec_matches_d1() {
        use tokio_util::codec::Encoder;
        let mut out = bytes::BytesMut::new();
        frame_codec()
            .encode(Bytes::from_static(b"abc"), &mut out)
            .unwrap();
        assert_eq!(&out[..], &[0, 0, 0, 3, b'a', b'b', b'c']);
        assert_eq!(MAX_FRAME_LEN, 16_777_216);
    }

    #[tokio::test]
    async fn pipelined_requests_are_answered_in_order() {
        let (addr, _stop, _task) = start(Echo).await;
        let mut s = TcpStream::connect(addr).await.unwrap();
        // Slowest first: an out-of-order server would answer 0 before 60.
        let requests: [&[u8]; 3] = [&[60, 1], &[30, 2], &[0, 3]];
        let mut bytes = Vec::new();
        for r in requests {
            bytes.extend(frame(r));
        }
        s.write_all(&bytes).await.unwrap();
        for r in requests {
            assert_eq!(read_frame(&mut s).await, r);
        }
    }

    #[tokio::test]
    async fn connections_are_independent() {
        let (addr, _stop, _task) = start(Echo).await;
        let mut slow = TcpStream::connect(addr).await.unwrap();
        let mut fast = TcpStream::connect(addr).await.unwrap();
        slow.write_all(&frame(&[200])).await.unwrap();
        fast.write_all(&frame(&[0, 9])).await.unwrap();
        let fast_answer =
            tokio::time::timeout(Duration::from_millis(150), read_frame(&mut fast)).await;
        assert_eq!(
            fast_answer.unwrap(),
            [0, 9],
            "not blocked by the slow connection"
        );
        assert_eq!(read_frame(&mut slow).await, [200]);
    }

    #[tokio::test]
    async fn empty_frame_is_a_request_too() {
        let (addr, _stop, _task) = start(Echo).await;
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(&frame(b"")).await.unwrap();
        assert_eq!(read_frame(&mut s).await, b"");
    }

    #[tokio::test]
    async fn oversized_frame_closes_the_connection() {
        let (addr, _stop, _task) = start(Echo).await;
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(&((MAX_FRAME_LEN as u32) + 1).to_be_bytes())
            .await
            .unwrap();
        assert!(closed(&mut s).await);
        // The server still accepts others.
        let mut t = TcpStream::connect(addr).await.unwrap();
        t.write_all(&frame(&[0, 7])).await.unwrap();
        assert_eq!(read_frame(&mut t).await, [0, 7]);
    }

    #[tokio::test]
    async fn close_action_closes_without_answer() {
        let (addr, _stop, _task) = start(Echo).await;
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(&frame(b"close")).await.unwrap();
        assert!(closed(&mut s).await);
    }

    #[tokio::test]
    async fn stub_handler_closes_every_connection() {
        let (addr, _stop, _task) = start(StubHandler).await;
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(&frame(b"\x00\x03\x00\x00")).await.unwrap();
        assert!(closed(&mut s).await);
    }

    #[tokio::test]
    async fn shutdown_stops_accepting_and_closes_idle_connections() {
        let (addr, stop, task) = start(Echo).await;
        let mut idle = TcpStream::connect(addr).await.unwrap();
        idle.write_all(&frame(&[0, 1])).await.unwrap();
        assert_eq!(read_frame(&mut idle).await, [0, 1]);

        stop.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
        assert!(closed(&mut idle).await);
        assert!(TcpStream::connect(addr).await.is_err());
    }
}
