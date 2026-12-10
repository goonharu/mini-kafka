//! `mk-gateway`: the chat in a browser.
//!
//! Serves one page (`web/index.html`) and a WebSocket at `/ws?user=..&room=..`.
//! Each socket is one chat client, the same as `mk-chat`: it sends with the
//! shared producer (key = room, so one room is one partition, D7) and reads
//! only its room's partition with a `PartitionReader` (assign mode, D14),
//! starting with the last messages of that partition. Browsers never reach the
//! brokers or etcd; only this gateway does.
//!
//! There is no login: names are not verified. Text is cleaned and limited, and
//! each socket is rate-limited.

mod chat;
mod limit;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::{StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use clap::Parser;
use mk_cli::admin::Admin;
use mk_cli::consume::{Event, PartitionReader, Start};
use mk_client::{Producer, ProducerConfig, Record};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};

use crate::limit::RateLimit;

/// The page, built into the binary.
const PAGE: &str = include_str!("../../../web/index.html");

/// How long the broker may hold an idle Fetch (long-poll).
const MAX_WAIT_MS: u32 = 1_000;

/// Longest wait for one broker response.
const TIMEOUT: Duration = Duration::from_secs(10);

/// Messages a socket may send in a burst, then one per [`REFILL`].
const BURST: u32 = 5;

/// How often a socket gets one more message to send.
const REFILL: Duration = Duration::from_secs(1);

/// Largest WebSocket message accepted from a browser, in bytes.
const MAX_FRAME: usize = 4 * 1024;

/// The chat in a browser, on Mini Kafka.
#[derive(Debug, Clone, Parser)]
#[command(name = "mk-gateway", version, about)]
struct Args {
    /// Address to listen on for browsers.
    #[arg(long, env = "GATEWAY_BIND", default_value = "127.0.0.1:8080")]
    bind: SocketAddr,

    /// Broker addresses to bootstrap from (host:port, comma-separated).
    #[arg(
        long,
        short,
        env = "MK_BOOTSTRAP",
        default_value = "localhost:9092",
        value_delimiter = ','
    )]
    bootstrap: Vec<String>,

    /// Topic holding every room.
    #[arg(long, env = "GATEWAY_TOPIC", default_value = "chat")]
    topic: String,

    /// How many earlier messages of the room's partition a new tab loads.
    #[arg(long, default_value_t = 50)]
    history: u64,

    /// Most browser tabs connected at once; each holds one broker connection.
    #[arg(long, env = "GATEWAY_MAX_CLIENTS", default_value_t = 100)]
    max_clients: usize,
}

/// What every request handler shares.
struct Gateway {
    args: Args,
    admin: Admin,
    producer: Producer,
    slots: Arc<Semaphore>,
}

/// The query of `/ws`.
#[derive(Debug, Deserialize)]
struct Join {
    user: String,
    room: String,
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    match run(Args::parse()).await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("mk-gateway: {e}");
            std::process::ExitCode::FAILURE
        }
    }
}

async fn run(args: Args) -> Result<(), String> {
    let producer = Producer::connect(ProducerConfig {
        bootstrap: args.bootstrap.clone(),
        client_id: "mk-gateway".into(),
        // A chat message is sent alone; waiting for a batch only adds delay.
        linger: Duration::ZERO,
        request_timeout: TIMEOUT,
        ..ProducerConfig::default()
    })
    .await
    .map_err(|e| format!("cannot start the producer: {e}"))?;
    let gateway = Arc::new(Gateway {
        admin: Admin::new(args.bootstrap.clone(), "mk-gateway".into(), TIMEOUT),
        producer: producer.clone(),
        slots: Arc::new(Semaphore::new(args.max_clients)),
        args: args.clone(),
    });
    let app = Router::new()
        .route("/", get(page))
        .route("/ws", get(socket))
        .route("/healthz", get(|| async { "ok" }))
        .with_state(gateway);

    let listener = tokio::net::TcpListener::bind(args.bind)
        .await
        .map_err(|e| format!("cannot listen on {}: {e}", args.bind))?;
    eprintln!("mk-gateway: listening on http://{}", args.bind);
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown())
        .await
        .map_err(|e| format!("server failed: {e}"))?;
    // Messages sent just before shutdown still go out.
    let _ = tokio::time::timeout(TIMEOUT, producer.flush()).await;
    Ok(())
}

/// Completes on Ctrl-C or SIGTERM (`docker stop`).
async fn shutdown() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {}
        () = term => {}
    }
}

/// `GET /`: the chat page.
async fn page() -> impl IntoResponse {
    (
        [
            (header::CACHE_CONTROL, "no-cache"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (header::REFERRER_POLICY, "no-referrer"),
        ],
        Html(PAGE),
    )
}

/// `GET /ws?user=..&room=..`: checks the names and a free slot, then upgrades.
async fn socket(
    State(gateway): State<Arc<Gateway>>,
    Query(join): Query<Join>,
    upgrade: WebSocketUpgrade,
) -> Response {
    if let Err(e) =
        chat::check_name("user", &join.user).and_then(|()| chat::check_name("room", &join.room))
    {
        return (StatusCode::BAD_REQUEST, e).into_response();
    }
    let Ok(permit) = gateway.slots.clone().try_acquire_owned() else {
        return (StatusCode::SERVICE_UNAVAILABLE, "the chat is full").into_response();
    };
    upgrade
        .max_message_size(MAX_FRAME)
        .on_upgrade(move |ws| session(gateway, join, ws, permit))
}

/// One browser tab in one room, until it closes.
async fn session(
    gateway: Arc<Gateway>,
    join: Join,
    mut ws: WebSocket,
    _slot: OwnedSemaphorePermit,
) {
    let args = &gateway.args;
    let partition = match find_partition(&gateway.admin, &args.topic, &join.room).await {
        Ok(p) => p,
        Err(e) => {
            let _ = send(&mut ws, json!({ "type": "error", "text": e })).await;
            return;
        }
    };
    let joined = json!({
        "type": "joined", "room": join.room, "user": join.user,
        "topic": args.topic, "partition": partition, "history": args.history,
    });
    if send(&mut ws, joined).await.is_err() {
        return;
    }

    let (events_tx, mut events) = mpsc::channel(256);
    let reader = tokio::spawn(
        PartitionReader {
            admin: gateway.admin.clone(),
            client_id: format!("mk-gateway-{}", join.user),
            topic: args.topic.clone(),
            partition,
            start: Start::Recent(args.history),
            max_wait_ms: MAX_WAIT_MS,
            timeout: TIMEOUT,
            events: events_tx,
        }
        .run(),
    );
    let (notice_tx, mut notices) = mpsc::channel::<String>(16);
    let mut limit = RateLimit::new(BURST, REFILL, Instant::now());

    loop {
        let out = tokio::select! {
            incoming = ws.recv() => match incoming {
                Some(Ok(WsMessage::Text(text))) => {
                    let Some(text) = chat::clean_text(text.as_str()) else { continue };
                    if !limit.allow(Instant::now()) {
                        json!({ "type": "notice", "text": "slow down: at most 1 message a second" })
                    } else {
                        let record = Record::new(args.topic.clone(), chat::encode(&join.user, &text))
                            .with_key(join.room.clone())
                            .with_partition(partition);
                        produce(&gateway.producer, record, notice_tx.clone()).await;
                        continue;
                    }
                }
                Some(Ok(WsMessage::Close(_)) | Err(_)) | None => break,
                Some(Ok(_)) => continue,
            },
            Some(event) = events.recv() => match event {
                Event::Message { message, .. } => {
                    match chat::decode(&join.room, message.key.as_ref(), message.value.as_ref()) {
                        Some(line) => json!({
                            "type": "message", "user": line.user, "text": line.text,
                            "offset": message.offset, "timestamp": message.timestamp,
                        }),
                        None => continue,
                    }
                }
                Event::Warning(w) => json!({ "type": "notice", "text": w }),
                Event::Failed(e) => {
                    let _ = send(&mut ws, json!({ "type": "error", "text": e })).await;
                    break;
                }
            },
            Some(text) = notices.recv() => json!({ "type": "notice", "text": text }),
        };
        if send(&mut ws, out).await.is_err() {
            break;
        }
    }
    reader.abort();
}

/// The partition holding `room` on `topic` (D7).
async fn find_partition(admin: &Admin, topic: &str, room: &str) -> Result<i32, String> {
    let metadata = admin
        .metadata(&[topic.to_owned()])
        .await
        .map_err(|e| format!("the cluster is not reachable: {e}"))?;
    let ids: Vec<i32> = metadata
        .topics
        .iter()
        .find(|t| t.name == topic)
        .ok_or_else(|| format!("topic {topic:?} does not exist"))?
        .partitions
        .iter()
        .map(|p| p.id)
        .collect();
    chat::room_partition(room, &ids).ok_or_else(|| format!("topic {topic:?} has no partitions"))
}

/// Queues `record`; a failure, now or when the broker answers, becomes a
/// notice. Success needs none: the message shows once the reader reads it back.
async fn produce(producer: &Producer, record: Record, notices: mpsc::Sender<String>) {
    match producer.send(record).await {
        Ok(delivery) => {
            tokio::spawn(async move {
                if let Err(e) = delivery.await {
                    let _ = notices.send(format!("not sent: {e}")).await;
                }
            });
        }
        Err(e) => {
            let _ = notices.send(format!("not sent: {e}")).await;
        }
    }
}

/// Sends one JSON message to the browser.
async fn send(ws: &mut WebSocket, value: Value) -> Result<(), axum::Error> {
    ws.send(WsMessage::Text(value.to_string().into())).await
}
