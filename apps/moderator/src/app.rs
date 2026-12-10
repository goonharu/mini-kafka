//! The moderator's group loop: the same as `mk-stats` (join, rebalance, one
//! reader per owned partition, commit on a timer, before each rebalance and
//! on SIGTERM; D13), but each fetched batch is reviewed and its moderation
//! events are acked before its offsets count as done. A crash between the two
//! repeats some events, never loses one (at-least-once, P3); hiding or banning
//! twice changes nothing.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use etcd_client::Client;
use mk_client::group::{GroupError, GroupMember, SESSION_TTL};
use mk_client::{Producer, ProducerConfig, Record};
use mk_protocol::Message;
use mk_stats::config::Config;
use mk_stats::reader::{Event, FetchSettings, PartitionReader};
use mk_stats::tally::Tally;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{Instant, MissedTickBehavior};

use crate::rules::{Rules, Strikes, ban_event, hide_event, parse_chat};

/// Client id in request headers and the prefix of the consumer id.
pub const CLIENT_ID: &str = "mk-moderator";
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_WAIT_MS: i32 = 1_000;
const RETRY_PAUSE: Duration = Duration::from_secs(1);
const MAX_COMMIT: usize = 128;
const LEAVE_TIMEOUT: Duration = Duration::from_secs(2);

/// An error that stops the app.
pub type AppError = Box<dyn std::error::Error + Send + Sync>;

enum Stop {
    Changed,
    NotOwner,
    Lost,
    Shutdown,
}

/// Reviews messages and writes moderation events.
pub struct Moderator {
    /// The word list and strike limit.
    pub rules: Rules,
    /// Strikes per user, counted by this member.
    pub strikes: Strikes,
    /// Writes to `events_topic`.
    pub producer: Producer,
    /// Where hide and ban events go.
    pub events_topic: String,
}

impl Moderator {
    /// Writes a hide event for each bad message of the batch, and a ban event
    /// when a user reaches the strike limit; returns once all are acked.
    async fn review(
        &mut self,
        topic: &str,
        partition: i32,
        messages: &[Message],
        shutdown: &mut Pin<&mut impl Future<Output = ()>>,
    ) -> bool {
        for m in messages {
            let Some((room, user, text)) = parse_chat(m.key.as_deref(), m.value.as_deref()) else {
                continue;
            };
            let Some(word) = self.rules.bad_word(&text) else {
                continue;
            };
            let hide = hide_event(topic, partition, m.offset, &room, &user, &word);
            if !self.publish(&user, hide, shutdown).await {
                return false;
            }
            let n = self.strikes.add(&user);
            println!(
                "hide {topic}/{partition}@{} in #{room} from {user:?} ({word:?}, strike {n})",
                m.offset
            );
            if !user.is_empty() && n == self.rules.strikes {
                let ban = ban_event(topic, partition, m.offset, &room, &user);
                if !self.publish(&user, ban, shutdown).await {
                    return false;
                }
                println!("ban {user:?} after {n} strikes");
            }
        }
        true
    }

    /// Sends one event and waits for its ack, retrying until it is stored.
    /// Returns `false` if `shutdown` came first.
    async fn publish(
        &self,
        user: &str,
        event: String,
        shutdown: &mut Pin<&mut impl Future<Output = ()>>,
    ) -> bool {
        loop {
            let record =
                Record::new(self.events_topic.clone(), event.clone()).with_key(user.to_owned());
            let sent = match self.producer.send(record).await {
                Ok(delivery) => delivery.await.map(|_| ()),
                Err(e) => Err(e),
            };
            match sent {
                Ok(()) => return true,
                Err(e) => {
                    warn(&format!("moderation event not stored yet, retrying: {e}"));
                    if pause(shutdown).await {
                        return false;
                    }
                }
            }
        }
    }
}

/// Runs until `shutdown` completes, then commits and leaves the group.
pub async fn run_until(
    config: Config,
    mut moderator: Moderator,
    shutdown: impl Future<Output = ()>,
) -> Result<(), AppError> {
    let mut shutdown = std::pin::pin!(shutdown);
    let settings = FetchSettings {
        bootstrap: config.bootstrap.clone(),
        client_id: CLIENT_ID.to_owned(),
        timeout: REQUEST_TIMEOUT,
        max_wait_ms: MAX_WAIT_MS,
    };
    let mut tally = Tally::new();

    let etcd = loop {
        match Client::connect(config.etcd_endpoints.clone(), None).await {
            Ok(client) => break client,
            Err(e) => {
                warn(&format!("cannot reach etcd: {e}"));
                if pause(&mut shutdown).await {
                    return Ok(());
                }
            }
        }
    };

    'member: loop {
        let joined = GroupMember::join(
            etcd.clone(),
            &config.group,
            CLIENT_ID,
            &config.topics,
            SESSION_TTL,
        )
        .await;
        let mut member = match joined {
            Ok(member) => member,
            Err(GroupError::InvalidName) => {
                return Err(format!(
                    "invalid group {:?} or topics {:?} (D9)",
                    config.group, config.topics
                )
                .into());
            }
            Err(e) => {
                warn(&format!("cannot join group {}: {e}", config.group));
                if pause(&mut shutdown).await {
                    return Ok(());
                }
                continue 'member;
            }
        };
        let id = member
            .membership()
            .map(|m| m.consumer_id().to_owned())
            .unwrap_or_default();
        println!("{id}: joined group {}", config.group);

        loop {
            let rebalanced = tokio::select! {
                r = member.rebalance() => Some(r),
                () = shutdown.as_mut() => None,
            };
            let Some(rebalanced) = rebalanced else {
                leave(member).await;
                return Ok(());
            };
            let (assignment, mut watch) = match rebalanced {
                Ok(done) => done,
                Err(GroupError::RebalanceFailed) => {
                    warn(&format!(
                        "{id}: rebalance gave up after 10 rounds; joining again"
                    ));
                    if pause(&mut shutdown).await {
                        return Ok(());
                    }
                    continue 'member;
                }
                Err(e) => {
                    warn(&format!("{id}: rebalance failed: {e}"));
                    if is_lost(&member) {
                        let _ = within(LEAVE_TIMEOUT, member.close()).await;
                        continue 'member;
                    }
                    if pause(&mut shutdown).await {
                        leave(member).await;
                        return Ok(());
                    }
                    continue;
                }
            };
            tally.assign(&assignment.partitions);
            let owned: Vec<String> = assignment
                .partitions
                .iter()
                .map(|o| {
                    let from = o
                        .committed
                        .map_or("the start".to_owned(), |c| c.to_string());
                    format!("{}/{} (from {from})", o.topic, o.partition)
                })
                .collect();
            println!(
                "{id}: moderates {} partitions: {}",
                owned.len(),
                owned.join(" ")
            );

            let (tx, mut events) = mpsc::channel(64);
            let mut readers = JoinSet::new();
            for o in &assignment.partitions {
                readers.spawn(
                    PartitionReader::new(
                        settings.clone(),
                        o.topic.clone(),
                        o.partition,
                        o.committed,
                        tx.clone(),
                    )
                    .run(),
                );
            }
            drop(tx);

            let Some(mut lost) = member.membership().map(|m| m.lost_signal()) else {
                let _ = within(LEAVE_TIMEOUT, member.close()).await;
                continue 'member;
            };
            let mut tick =
                tokio::time::interval_at(Instant::now() + config.interval, config.interval);
            tick.set_missed_tick_behavior(MissedTickBehavior::Delay);

            let stop = loop {
                if *lost.borrow() {
                    break Stop::Lost;
                }
                tokio::select! {
                    Some(event) = events.recv() => match event {
                        Event::Fetched { topic, partition, messages, next, high_watermark } => {
                            if !moderator.review(&topic, partition, &messages, &mut shutdown).await {
                                break Stop::Shutdown;
                            }
                            tally.record(&topic, partition, messages.iter().map(|m| m.key.as_deref()), next, high_watermark);
                        }
                        Event::Warning(text) => warn(&text),
                        Event::Failed(text) => eprintln!("error: {text} (not read again until the next rebalance)"),
                    },
                    _ = tick.tick() => match commit(&mut member, &mut tally).await {
                        Ok(()) => {}
                        Err(GroupError::NotOwner) => break Stop::NotOwner,
                        Err(e) => warn(&format!("{id}: commit failed: {e}")),
                    },
                    changed = watch.changed() => {
                        if let Err(e) = changed {
                            warn(&format!("{id}: group watch failed, re-reading: {e}"));
                        }
                        break Stop::Changed;
                    }
                    signal = lost.changed() => {
                        if signal.is_err() {
                            break Stop::Lost;
                        }
                    }
                    () = shutdown.as_mut() => break Stop::Shutdown,
                }
            };
            readers.shutdown().await;

            match stop {
                Stop::Changed => {
                    println!("{id}: group changed; committing and rebalancing");
                    if let Err(e) = commit(&mut member, &mut tally).await {
                        warn(&format!("{id}: commit before rebalance failed: {e}"));
                    }
                }
                Stop::NotOwner => println!("{id}: a partition has a new owner; rebalancing"),
                Stop::Lost => {
                    warn(&format!(
                        "{id}: member lease lost; joining again with a new consumer id"
                    ));
                    let _ = within(LEAVE_TIMEOUT, member.close()).await;
                    continue 'member;
                }
                Stop::Shutdown => {
                    if let Err(e) = commit(&mut member, &mut tally).await {
                        warn(&format!("{id}: final commit failed: {e}"));
                    }
                    leave(member).await;
                    println!("{id}: left group {}", config.group);
                    return Ok(());
                }
            }
        }
    }
}

/// Starts the producer for moderation events.
pub async fn producer(config: &Config) -> Result<Producer, AppError> {
    Ok(Producer::connect(ProducerConfig {
        bootstrap: config.bootstrap.clone(),
        client_id: CLIENT_ID.into(),
        linger: Duration::ZERO,
        request_timeout: REQUEST_TIMEOUT,
        ..ProducerConfig::default()
    })
    .await?)
}

async fn commit(member: &mut GroupMember, tally: &mut Tally) -> Result<(), GroupError> {
    let offsets = tally.to_commit();
    for chunk in offsets.chunks(MAX_COMMIT) {
        member.commit(chunk).await?;
        tally.mark_committed(chunk);
    }
    Ok(())
}

fn is_lost(member: &GroupMember) -> bool {
    member.membership().is_none_or(|m| m.is_lost())
}

async fn leave(member: GroupMember) {
    if let Err(e) = within(LEAVE_TIMEOUT, member.close()).await {
        warn(&format!(
            "leaving the group failed (the lease expires anyway): {e}"
        ));
    }
}

async fn within<E: std::fmt::Display>(
    limit: Duration,
    fut: impl Future<Output = Result<(), E>>,
) -> Result<(), String> {
    match tokio::time::timeout(limit, fut).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(e.to_string()),
        Err(_) => Err(format!("no answer within {limit:?}")),
    }
}

async fn pause<F: Future<Output = ()>>(shutdown: &mut Pin<&mut F>) -> bool {
    tokio::select! {
        () = tokio::time::sleep(RETRY_PAUSE) => false,
        () = shutdown.as_mut() => true,
    }
}

fn warn(text: &str) {
    eprintln!("warning: {text}");
}
