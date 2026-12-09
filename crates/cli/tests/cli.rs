//! End-to-end tests: the real `mk` binary against a fake single broker.
//!
//! The fake broker speaks the wire protocol through `mk-protocol` and keeps
//! an in-memory log. (A copy of the one in `crates/client/tests`; sharing it
//! would need a test-support crate, which is a workspace layout decision.)

use std::collections::HashMap;
use std::process::{Output, Stdio};
use std::sync::{Arc, Mutex};

use bytes::BytesMut;
use futures_util::{SinkExt, StreamExt};
use mk_protocol::{
    BrokerMetadata, CreateTopicResponse, ErrorCode, FetchResponse, ListOffsetsRequest,
    ListOffsetsResponse, Message, MetadataResponse, PartitionMetadata, ProduceResponse, Request,
    Response, TopicMetadata, assign_offsets, decode_message_set, encode_message_set, frame_codec,
};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::process::Command;
use tokio_util::codec::Framed;

const TOPIC: &str = "chat";

type Log = Arc<Mutex<HashMap<i32, Vec<Message>>>>;

/// Topics made with CreateTopic, and their partition counts.
type Created = Arc<Mutex<HashMap<String, i32>>>;

/// Partitions whose ListOffsets answers with an error code instead.
type Faults = Arc<Mutex<HashMap<i32, ErrorCode>>>;

struct FakeBroker {
    addr: String,
    log: Log,
    created: Created,
    faults: Faults,
}

impl FakeBroker {
    async fn start(partitions: i32) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let log = Log::default();
        let created = Created::default();
        let faults = Faults::default();
        let (shared_log, shared_created, shared_faults) =
            (Arc::clone(&log), Arc::clone(&created), Arc::clone(&faults));
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(serve(
                    stream,
                    addr.port(),
                    partitions,
                    Arc::clone(&shared_log),
                    Arc::clone(&shared_created),
                    Arc::clone(&shared_faults),
                ));
            }
        });
        Self {
            addr: addr.to_string(),
            log,
            created,
            faults,
        }
    }

    fn created(&self) -> HashMap<String, i32> {
        self.created.lock().unwrap().clone()
    }

    /// From now on, ListOffsets for `partition` answers `code`.
    fn fail_list_offsets(&self, partition: i32, code: ErrorCode) {
        self.faults.lock().unwrap().insert(partition, code);
    }

    fn values(&self, partition: i32) -> Vec<String> {
        self.log
            .lock()
            .unwrap()
            .get(&partition)
            .map(|log| {
                log.iter()
                    .map(|m| String::from_utf8(m.value.clone().unwrap().to_vec()).unwrap())
                    .collect()
            })
            .unwrap_or_default()
    }

    fn keys(&self, partition: i32) -> Vec<String> {
        self.log.lock().unwrap()[&partition]
            .iter()
            .map(|m| String::from_utf8(m.key.clone().unwrap().to_vec()).unwrap())
            .collect()
    }
}

async fn serve(
    stream: TcpStream,
    port: u16,
    partitions: i32,
    log: Log,
    created: Created,
    faults: Faults,
) {
    let mut framed = Framed::new(stream, frame_codec());
    while let Some(Ok(frame)) = framed.next().await {
        let (header, request) = Request::decode(frame).unwrap();
        let response = handle(request, port, partitions, &log, &created, &faults);
        let mut out = BytesMut::new();
        response.encode(header.correlation_id, &mut out).unwrap();
        if framed.send(out.freeze()).await.is_err() {
            return;
        }
    }
}

fn handle(
    request: Request,
    port: u16,
    partitions: i32,
    log: &Log,
    created: &Created,
    faults: &Faults,
) -> Response {
    let mut log = log.lock().unwrap();
    let known = |topic: &str, p: i32| topic == TOPIC && (0..partitions).contains(&p);
    match request {
        Request::Metadata(req) => {
            let wanted = req.topics.is_empty() || req.topics.iter().any(|t| t == TOPIC);
            MetadataResponse {
                brokers: vec![BrokerMetadata {
                    id: 1,
                    host: "127.0.0.1".to_owned(),
                    port,
                }],
                topics: if wanted {
                    vec![TopicMetadata {
                        name: TOPIC.to_owned(),
                        partitions: (0..partitions)
                            .map(|id| PartitionMetadata { id, leader: 1 })
                            .collect(),
                    }]
                } else {
                    vec![]
                },
            }
            .into()
        }
        Request::Produce(mut req) => {
            if !known(&req.topic, req.partition) {
                return ProduceResponse::failed(ErrorCode::UnknownTopicOrPartition).into();
            }
            let partition_log = log.entry(req.partition).or_default();
            let base_offset = i64::try_from(partition_log.len()).unwrap();
            assign_offsets(&mut req.message_set, base_offset).unwrap();
            partition_log.extend(decode_message_set(req.message_set.freeze()).unwrap());
            ProduceResponse {
                error: ErrorCode::None,
                base_offset,
            }
            .into()
        }
        Request::ListOffsets(req) => {
            if !known(&req.topic, req.partition) {
                return ListOffsetsResponse::failed(ErrorCode::UnknownTopicOrPartition).into();
            }
            if let Some(&code) = faults.lock().unwrap().get(&req.partition) {
                return ListOffsetsResponse::failed(code).into();
            }
            let len = log.get(&req.partition).map_or(0, Vec::len);
            let offset = match req.time {
                ListOffsetsRequest::EARLIEST => 0,
                ListOffsetsRequest::LATEST => i64::try_from(len).unwrap(),
                _ => return ListOffsetsResponse::failed(ErrorCode::Unknown).into(),
            };
            ListOffsetsResponse {
                error: ErrorCode::None,
                offset,
            }
            .into()
        }
        Request::Fetch(req) => {
            // Answers at once (no long-poll), like a broker before it has one.
            if !known(&req.topic, req.partition) {
                return FetchResponse::failed(ErrorCode::UnknownTopicOrPartition).into();
            }
            let partition_log = log.get(&req.partition).map_or(&[][..], Vec::as_slice);
            let high_watermark = i64::try_from(partition_log.len()).unwrap();
            let Ok(start) = usize::try_from(req.offset) else {
                return FetchResponse::failed(ErrorCode::OffsetOutOfRange).into();
            };
            if req.offset > high_watermark {
                return FetchResponse::failed(ErrorCode::OffsetOutOfRange).into();
            }
            let mut set = BytesMut::new();
            encode_message_set(&mut set, &partition_log[start..]).unwrap();
            FetchResponse {
                error: ErrorCode::None,
                high_watermark,
                message_set: set.freeze(),
            }
            .into()
        }
        Request::CreateTopic(req) => {
            if let Err(error) = req.validate() {
                return CreateTopicResponse { error }.into();
            }
            let mut created = created.lock().unwrap();
            let error = if req.topic == TOPIC || created.contains_key(&req.topic) {
                ErrorCode::TopicAlreadyExists
            } else {
                created.insert(req.topic, req.partitions);
                ErrorCode::None
            };
            CreateTopicResponse { error }.into()
        }
    }
}

/// Runs `mk` with `args`, feeding `stdin`. `MK_BOOTSTRAP` is cleared unless
/// `bootstrap_env` sets it.
async fn mk(args: &[&str], stdin: &str, bootstrap_env: Option<&str>) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_mk"));
    command
        .args(args)
        .env_remove("MK_BOOTSTRAP")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(addr) = bootstrap_env {
        command.env("MK_BOOTSTRAP", addr);
    }
    let mut child = command.spawn().unwrap();
    let mut input = child.stdin.take().unwrap();
    input.write_all(stdin.as_bytes()).await.unwrap();
    drop(input); // EOF
    child.wait_with_output().await.unwrap()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn produce_sends_every_line_and_reports() {
    let broker = FakeBroker::start(1).await;
    let out = mk(
        &["-b", &broker.addr, "produce", TOPIC],
        "one\ntwo\nthree\n",
        None,
    )
    .await;
    assert!(out.status.success(), "stderr: {}", text(&out.stderr));
    assert_eq!(text(&out.stderr), "produced 3 records to chat\n");
    assert_eq!(text(&out.stdout), "");
    assert_eq!(broker.values(0), ["one", "two", "three"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn produce_with_key_separator_reports_bad_lines_and_fails() {
    let broker = FakeBroker::start(1).await;
    let out = mk(
        &[
            "-b",
            &broker.addr,
            "produce",
            TOPIC,
            "--key-separator",
            ":",
            "-v",
        ],
        "room-1:hello\nno separator here\nroom-2:bye\n",
        None,
    )
    .await;
    assert!(!out.status.success());
    assert_eq!(
        text(&out.stdout),
        "line 1: partition 0 offset 0\nline 3: partition 0 offset 1\n"
    );
    let stderr = text(&out.stderr);
    assert!(
        stderr.contains("line 2: no key separator \":\" in line"),
        "{stderr}"
    );
    assert!(
        stderr.ends_with("produced 2 records to chat, 1 failed\n"),
        "{stderr}"
    );
    assert_eq!(broker.values(0), ["hello", "bye"]);
    assert_eq!(broker.keys(0), ["room-1", "room-2"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn produce_to_a_missing_topic_fails_each_line() {
    let broker = FakeBroker::start(1).await;
    let out = mk(&["-b", &broker.addr, "produce", "nope"], "x\n", None).await;
    assert!(!out.status.success());
    let stderr = text(&out.stderr);
    assert!(
        stderr.contains("line 1: unknown topic \"nope\""),
        "{stderr}"
    );
    assert!(
        stderr.contains("produced 0 records to nope, 1 failed"),
        "{stderr}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn offsets_show_what_was_produced() {
    let broker = FakeBroker::start(2).await;
    let produced = mk(&["-b", &broker.addr, "produce", TOPIC], "a\nb\nc\n", None).await;
    assert!(produced.status.success());
    // Keyless records go round-robin: partition 0 gets a and c, 1 gets b.
    let out = mk(&["-b", &broker.addr, "offsets", TOPIC], "", None).await;
    assert!(out.status.success(), "stderr: {}", text(&out.stderr));
    assert_eq!(
        text(&out.stdout),
        "TOPIC  PARTITION  EARLIEST  LATEST  MESSAGES\n\
         chat   0          0         2       2\n\
         chat   1          0         1       1\n"
    );

    let one = mk(&["-b", &broker.addr, "offsets", TOPIC, "-p", "1"], "", None).await;
    assert!(text(&one.stdout).contains("chat   1"));
    assert!(!text(&one.stdout).contains("chat   0"));

    let missing = mk(&["-b", &broker.addr, "offsets", TOPIC, "-p", "7"], "", None).await;
    assert!(!missing.status.success());
    assert!(text(&missing.stderr).contains("has no partition 7"));
}

#[tokio::test(flavor = "multi_thread")]
async fn offsets_show_a_failed_partition_in_its_row_and_exit_1() {
    let broker = FakeBroker::start(3).await;
    let addr = broker.addr.clone();
    mk(&["-b", &addr, "produce", TOPIC, "-p", "0"], "a\nb\n", None).await;
    mk(&["-b", &addr, "produce", TOPIC, "-p", "2"], "c\n", None).await;
    broker.fail_list_offsets(1, ErrorCode::Unknown);

    let out = mk(&["-b", &addr, "offsets", TOPIC], "", None).await;
    assert_eq!(out.status.code(), Some(1), "stderr: {}", text(&out.stderr));
    assert_eq!(text(&out.stderr), "");
    assert_eq!(
        text(&out.stdout),
        "TOPIC  PARTITION  EARLIEST  LATEST  MESSAGES\n\
         chat   0          0         2       2\n\
         chat   1          broker error -1 (Unknown)\n\
         chat   2          0         1       1\n"
    );

    // Asked alone, the failed partition still gets its row.
    let one = mk(&["-b", &addr, "offsets", TOPIC, "-p", "1"], "", None).await;
    assert_eq!(one.status.code(), Some(1));
    assert_eq!(
        text(&one.stdout),
        "TOPIC  PARTITION  EARLIEST  LATEST  MESSAGES\n\
         chat   1          broker error -1 (Unknown)\n"
    );

    // A healthy partition alone still succeeds.
    let healthy = mk(&["-b", &addr, "offsets", TOPIC, "-p", "2"], "", None).await;
    assert!(healthy.status.success());
}

#[tokio::test(flavor = "multi_thread")]
async fn offsets_of_a_missing_topic_fail_the_whole_command() {
    let broker = FakeBroker::start(1).await;
    let out = mk(&["-b", &broker.addr, "offsets", "nope"], "", None).await;
    assert!(!out.status.success());
    assert_eq!(text(&out.stdout), "");
    assert_eq!(text(&out.stderr), "mk: topic \"nope\" does not exist\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn topics_lists_brokers_and_partitions() {
    let broker = FakeBroker::start(2).await;
    let out = mk(&["topics"], "", Some(&broker.addr)).await;
    assert!(out.status.success(), "stderr: {}", text(&out.stderr));
    let stdout = text(&out.stdout);
    assert!(
        stdout.contains(&format!("1       {}", broker.addr)),
        "{stdout}"
    );
    assert!(stdout.contains("chat   0          1"), "{stdout}");
    assert!(stdout.contains("chat   1          1"), "{stdout}");

    let missing = mk(&["-b", &broker.addr, "topics", "nope"], "", None).await;
    assert!(!missing.status.success());
    assert_eq!(text(&missing.stderr), "topic \"nope\" does not exist\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn unreachable_bootstrap_is_a_clear_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    drop(listener);
    let out = mk(&["-b", &addr, "topics"], "", None).await;
    assert!(!out.status.success());
    assert_eq!(text(&out.stderr), "mk: no bootstrap broker answered\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn create_makes_a_topic_once() {
    let broker = FakeBroker::start(1).await;
    let args = ["-b", &broker.addr, "create", "news", "--partitions", "3"];
    let out = mk(&args, "", None).await;
    assert!(out.status.success(), "stderr: {}", text(&out.stderr));
    assert_eq!(
        text(&out.stdout),
        "created topic \"news\" with 3 partitions\n"
    );
    assert_eq!(broker.created(), HashMap::from([("news".to_owned(), 3)]));

    let again = mk(&["-b", &broker.addr, "create", "news"], "", None).await;
    assert!(!again.status.success());
    assert_eq!(text(&again.stderr), "mk: topic \"news\" already exists\n");

    let args = ["-b", &broker.addr, "create", "news", "--if-not-exists"];
    let tolerant = mk(&args, "", None).await;
    assert!(
        tolerant.status.success(),
        "stderr: {}",
        text(&tolerant.stderr)
    );
    assert_eq!(text(&tolerant.stdout), "topic \"news\" already exists\n");
    assert_eq!(broker.created().len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn create_defaults_to_one_partition() {
    let broker = FakeBroker::start(1).await;
    let out = mk(&["-b", &broker.addr, "create", "solo"], "", None).await;
    assert!(out.status.success(), "stderr: {}", text(&out.stderr));
    assert_eq!(
        text(&out.stdout),
        "created topic \"solo\" with 1 partition\n"
    );
    assert_eq!(broker.created(), HashMap::from([("solo".to_owned(), 1)]));
}

#[tokio::test(flavor = "multi_thread")]
async fn create_rejects_bad_requests_before_sending() {
    // Nothing listens here, so these errors can only come from the CLI's
    // own checks: sending would have failed with "no bootstrap broker".
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    drop(listener);

    let name = mk(&["-b", &addr, "create", "chat room"], "", None).await;
    assert!(!name.status.success());
    let stderr = text(&name.stderr);
    assert!(
        stderr.starts_with("mk: invalid topic name \"chat room\": use 1 to 200 characters"),
        "{stderr}"
    );

    let upper = mk(&["-b", &addr, "create", "Chat"], "", None).await;
    assert!(!upper.status.success());
    let stderr = text(&upper.stderr);
    assert!(
        stderr.starts_with("mk: invalid topic name \"Chat\"") && stderr.contains("lowercase"),
        "{stderr}"
    );

    let dot = mk(&["-b", &addr, "create", ".."], "", None).await;
    assert!(!dot.status.success());
    let stderr = text(&dot.stderr);
    assert!(
        stderr.starts_with("mk: invalid topic name \"..\"") && stderr.contains("reserved"),
        "{stderr}"
    );

    let args = ["-b", &addr, "create", "chat", "--partitions", "129"];
    let count = mk(&args, "", None).await;
    assert!(!count.status.success());
    assert_eq!(
        text(&count.stderr),
        "mk: invalid partition count 129: use 1 to 128\n"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn help_lists_the_commands() {
    let out = mk(&["--help"], "", None).await;
    assert!(out.status.success());
    let stdout = text(&out.stdout);
    for command in ["create", "produce", "topics", "offsets", "consume"] {
        assert!(stdout.contains(command), "{stdout}");
    }
}

/// Runs `mk` with `args` and no stdin, giving up after 20 s.
async fn mk_with_limit(args: &[&str]) -> Output {
    let run = mk(args, "", None);
    tokio::time::timeout(std::time::Duration::from_secs(20), run)
        .await
        .expect("mk did not finish within 20 s")
}

#[tokio::test(flavor = "multi_thread")]
async fn consume_from_beginning_reads_every_partition() {
    let broker = FakeBroker::start(2).await;
    let addr = broker.addr.clone();
    mk(&["-b", &addr, "produce", TOPIC, "-p", "0"], "a\nb\n", None).await;
    mk(&["-b", &addr, "produce", TOPIC, "-p", "1"], "c\n", None).await;

    let out = mk_with_limit(&[
        "-b",
        &addr,
        "consume",
        TOPIC,
        "--from-beginning",
        "-n",
        "3",
        "-v",
    ])
    .await;
    assert!(out.status.success(), "stderr: {}", text(&out.stderr));
    let stdout = text(&out.stdout);
    let mut lines: Vec<&str> = stdout.lines().collect();
    lines.sort_unstable();
    assert_eq!(
        lines,
        [
            "partition 0 offset 0: a",
            "partition 0 offset 1: b",
            "partition 1 offset 0: c",
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn consume_prints_messages_produced_after_it_starts() {
    let broker = FakeBroker::start(1).await;
    let addr = broker.addr.clone();
    mk(&["-b", &addr, "produce", TOPIC], "old\n", None).await;

    let consumer = tokio::spawn({
        let addr = addr.clone();
        async move { mk_with_limit(&["-b", &addr, "consume", TOPIC, "-n", "2"]).await }
    });
    // Give the consumer time to find the latest offset before producing.
    tokio::time::sleep(std::time::Duration::from_millis(800)).await;
    mk(&["-b", &addr, "produce", TOPIC], "new1\nnew2\n", None).await;

    let out = consumer.await.unwrap();
    assert!(out.status.success(), "stderr: {}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "new1\nnew2\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn consume_key_separator_round_trips_with_produce() {
    let broker = FakeBroker::start(1).await;
    let addr = broker.addr.clone();
    let lines = "room-1:hello\nroom-2:bye\n";
    mk(
        &["-b", &addr, "produce", TOPIC, "--key-separator", ":"],
        lines,
        None,
    )
    .await;

    let args = [
        "-b",
        &addr,
        "consume",
        TOPIC,
        "--from-beginning",
        "-n",
        "2",
        "--key-separator",
        ":",
    ];
    let out = mk_with_limit(&args).await;
    assert!(out.status.success(), "stderr: {}", text(&out.stderr));
    assert_eq!(text(&out.stdout), lines);
}

#[tokio::test(flavor = "multi_thread")]
async fn consume_a_missing_topic_or_partition_fails_at_once() {
    let broker = FakeBroker::start(1).await;
    let out = mk_with_limit(&["-b", &broker.addr, "consume", "nope"]).await;
    assert!(!out.status.success());
    assert_eq!(text(&out.stderr), "mk: topic \"nope\" does not exist\n");

    let out = mk_with_limit(&["-b", &broker.addr, "consume", TOPIC, "-p", "5"]).await;
    assert!(!out.status.success());
    assert_eq!(text(&out.stderr), "mk: topic \"chat\" has no partition 5\n");
}
