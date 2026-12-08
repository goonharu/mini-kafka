//! `mk-chat`: a terminal group chat on Mini Kafka (P4).
//!
//! Each room is a key on the `chat` topic, so a room lives on one partition
//! (D7). The app reads only that partition, in assign mode with no group and
//! no etcd (D14), long-polling for new messages, and produces what the user
//! types to the same partition. A sent message shows up once it comes back
//! from the log: what everyone sees is exactly what the broker stored.

mod app;
mod chat;

use std::process::ExitCode;
use std::time::Duration;

use clap::Parser;
use mk_cli::admin::Admin;
use mk_cli::consume::{PartitionReader, Start};
use mk_client::{Producer, ProducerConfig, Record};
use ratatui::crossterm::event::{self, Event as TermEvent, KeyEvent};
use tokio::sync::mpsc;

use crate::app::{Action, App};

/// Group chat in the terminal, on Mini Kafka.
#[derive(Debug, Parser)]
#[command(name = "mk-chat", version, about)]
struct Args {
    /// Your name in the chat: letters, digits, '-', '_' or '.'.
    #[arg(long, short, env = "MK_USER")]
    user: String,

    /// Room to join; each room is a key on the topic.
    #[arg(long, short, default_value = "general")]
    room: String,

    /// Topic holding every room.
    #[arg(long, short, default_value = "chat")]
    topic: String,

    /// How many earlier messages of the room's partition to load on start.
    #[arg(long, default_value_t = 50)]
    history: u64,

    /// Broker addresses to bootstrap from (host:port, comma-separated).
    #[arg(
        long,
        short,
        env = "MK_BOOTSTRAP",
        default_value = "localhost:9092",
        value_delimiter = ','
    )]
    bootstrap: Vec<String>,

    /// Longest wait for one broker response, in milliseconds.
    #[arg(long, default_value_t = 10_000)]
    timeout_ms: u64,
}

/// How long the broker may hold each Fetch: new messages arrive at once,
/// this only bounds an idle wait.
const MAX_WAIT_MS: u32 = 1_000;

#[tokio::main]
async fn main() -> ExitCode {
    match run(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("mk-chat: {e}");
            ExitCode::FAILURE
        }
    }
}

/// Input from the keyboard thread.
enum Input {
    /// A key.
    Key(KeyEvent),
    /// The terminal changed size: draw again.
    Redraw,
}

async fn run(args: Args) -> Result<(), String> {
    chat::check_name("room", &args.room)?;
    chat::check_name("user", &args.user)?;
    let timeout = Duration::from_millis(args.timeout_ms);
    let client_id = format!("mk-chat-{}", args.user);

    // Find the room's partition before taking over the terminal, so a
    // missing topic or unreachable cluster is a plain error message.
    let admin = Admin::new(args.bootstrap.clone(), client_id.clone(), timeout);
    let metadata = admin
        .metadata(std::slice::from_ref(&args.topic))
        .await
        .map_err(|e| e.to_string())?;
    let ids: Vec<i32> = metadata
        .topics
        .iter()
        .find(|t| t.name == args.topic)
        .ok_or_else(|| {
            format!(
                "topic {0:?} does not exist; create it with `mk create {0} --partitions 6`",
                args.topic
            )
        })?
        .partitions
        .iter()
        .map(|p| p.id)
        .collect();
    let partition = chat::room_partition(&args.room, &ids)
        .ok_or_else(|| format!("topic {:?} has no partitions", args.topic))?;

    let producer = Producer::connect(ProducerConfig {
        bootstrap: args.bootstrap.clone(),
        client_id: client_id.clone(),
        // A chat message is sent alone; waiting for a batch only adds delay.
        linger: Duration::ZERO,
        request_timeout: timeout,
        ..ProducerConfig::default()
    })
    .await
    .map_err(|e| format!("cannot start the producer: {e}"))?;

    let (events_tx, mut events) = mpsc::channel(1024);
    let reader = tokio::spawn(
        PartitionReader {
            admin,
            client_id,
            topic: args.topic.clone(),
            partition,
            start: Start::Recent(args.history),
            max_wait_ms: MAX_WAIT_MS,
            timeout,
            events: events_tx,
        }
        .run(),
    );
    let (input_tx, mut input) = mpsc::channel(64);
    // crossterm's `read` blocks, so it gets its own thread; it ends when the
    // app drops the receiver.
    std::thread::spawn(move || read_keyboard(&input_tx));
    let (notice_tx, mut notices) = mpsc::channel(64);

    let mut app = App::new(&args.room, &args.user, &args.topic, partition);
    app.notice(format!(
        "joined #{} as {}: reading {}/{partition} (last {} messages, then live)",
        args.room, args.user, args.topic, args.history
    ));

    let mut terminal = ratatui::init();
    let result = loop {
        if let Err(e) = terminal.draw(|frame| app.render(frame)) {
            break Err(format!("cannot draw: {e}"));
        }
        tokio::select! {
            Some(next) = input.recv() => match next {
                Input::Key(key) => match app.on_key(key) {
                    Action::Quit => break Ok(()),
                    Action::Send(text) => {
                        let record = Record::new(args.topic.clone(), chat::encode(&args.user, &text))
                            .with_key(args.room.clone())
                            .with_partition(partition);
                        send(&producer, record, notice_tx.clone()).await;
                    }
                    Action::None => {}
                },
                Input::Redraw => {}
            },
            Some(event) = events.recv() => app.on_reader(event),
            Some(text) = notices.recv() => app.notice(text),
            else => break Ok(()),
        }
    };
    ratatui::restore();
    reader.abort();
    // Messages typed just before quitting still go out.
    if tokio::time::timeout(timeout, producer.flush())
        .await
        .is_err()
    {
        eprintln!("mk-chat: gave up waiting for the last messages to be sent");
    }
    result
}

/// Queues `record`; a failure, now or when the broker answers, becomes a
/// notice on screen. Success needs no notice: the message itself appears
/// once the reader fetches it back.
async fn send(producer: &Producer, record: Record, notices: mpsc::Sender<String>) {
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

/// Forwards key presses and resizes until the app stops listening or the
/// terminal fails.
fn read_keyboard(input: &mpsc::Sender<Input>) {
    loop {
        let next = match event::read() {
            Ok(TermEvent::Key(key)) => Input::Key(key),
            Ok(TermEvent::Resize(..)) => Input::Redraw,
            Ok(_) => continue,
            Err(_) => return,
        };
        if input.blocking_send(next).is_err() {
            return;
        }
    }
}
