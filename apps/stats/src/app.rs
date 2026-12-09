//! The group loop: join, rebalance, read the owned partitions, print counts
//! and lag, commit (D13, etcd-keys.md §6–8).
//!
//! On a watch event the member commits what it counted, stops its readers and
//! rebalances. On `NotOwner` it rebalances without committing. On a lost lease
//! it first tries to leave (revoke the old lease, at most [`LEAVE_TIMEOUT`]),
//! since keep-alive can fail while etcd still holds the lease and its owner
//! keys, then joins again as a new member (new consumer id). On Ctrl-C or
//! SIGTERM it commits and leaves the group (also at most [`LEAVE_TIMEOUT`]),
//! so the others rebalance at once instead of after the lease expires.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use etcd_client::Client;
use mk_client::group::{GroupError, GroupMember, SESSION_TTL};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{Instant, MissedTickBehavior};

use crate::config::Config;
use crate::reader::{Event, FetchSettings, PartitionReader};
use crate::tally::Tally;

/// Client id in request headers and the prefix of the consumer id.
pub const CLIENT_ID: &str = "mk-stats";
/// Limit on each broker connect and request (a Fetch adds its long-poll wait).
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
/// How long the broker may hold a Fetch with no new messages.
const MAX_WAIT_MS: i32 = 1_000;
/// Wait before joining or rebalancing again after a failure.
const RETRY_PAUSE: Duration = Duration::from_secs(1);
/// Most partitions in one guarded commit (etcd's default `--max-txn-ops`).
const MAX_COMMIT: usize = 128;
/// Most time a leave (before a rejoin, or on shutdown) may take: etcd may hang,
/// and `docker stop` must still exit cleanly.
const LEAVE_TIMEOUT: Duration = Duration::from_secs(2);

/// An error that stops the app.
pub type AppError = Box<dyn std::error::Error + Send + Sync>;

/// Why the member stopped reading its current assignment.
enum Stop {
    /// The watch saw a member or partition change (or failed): rebalance.
    Changed,
    /// A commit found a partition owned by someone else: rebalance.
    NotOwner,
    /// The member lease is lost: join again.
    Lost,
    /// Ctrl-C or SIGTERM: commit and leave.
    Shutdown,
}

/// Runs until Ctrl-C or SIGTERM.
pub async fn run(config: Config) -> Result<(), AppError> {
    run_until(config, shutdown_signal()).await
}

/// Runs until `shutdown` completes, then commits and leaves the group.
/// Retries etcd and broker failures; returns an error only for an invalid
/// group or topic name (D9).
pub async fn run_until(config: Config, shutdown: impl Future<Output = ()>) -> Result<(), AppError> {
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
                    // The member has already left the group (D13).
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
                        leave_before_rejoin(member, &id).await;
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
                .map(|o| format!("{}/{}", o.topic, o.partition))
                .collect();
            println!(
                "{id}: owns {} partitions at etcd revision {}: {}",
                owned.len(),
                assignment.revision,
                owned.join(" ")
            );

            // A new channel per assignment, so no event from a stopped reader
            // reaches the next assignment's tally.
            let (tx, mut events) = mpsc::channel(1024);
            let mut readers = JoinSet::new();
            for o in &assignment.partitions {
                let reader = PartitionReader::new(
                    settings.clone(),
                    o.topic.clone(),
                    o.partition,
                    o.committed,
                    tx.clone(),
                );
                readers.spawn(reader.run());
            }
            drop(tx);

            let Some(mut lost) = member.membership().map(|m| m.lost_signal()) else {
                leave_before_rejoin(member, &id).await;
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
                    Some(event) = events.recv() => handle(&mut tally, event),
                    _ = tick.tick() => {
                        print!("== {id} ==\n{}", tally.report());
                        match commit(&mut member, &mut tally).await {
                            Ok(()) => {}
                            Err(GroupError::NotOwner) => break Stop::NotOwner,
                            Err(e) => warn(&format!("{id}: commit failed: {e}")),
                        }
                    }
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
                Stop::NotOwner => {
                    println!("{id}: a partition has a new owner; rebalancing");
                }
                Stop::Lost => {
                    warn(&format!(
                        "{id}: member lease lost; joining again with a new consumer id"
                    ));
                    leave_before_rejoin(member, &id).await;
                    continue 'member;
                }
                Stop::Shutdown => {
                    if let Err(e) = commit(&mut member, &mut tally).await {
                        warn(&format!("{id}: final commit failed: {e}"));
                    }
                    print!("== {id} (final) ==\n{}", tally.report());
                    leave(member).await;
                    return Ok(());
                }
            }
        }
    }
}

/// Applies one reader event to the tally, or prints it.
fn handle(tally: &mut Tally, event: Event) {
    match event {
        Event::Fetched {
            topic,
            partition,
            messages,
            next,
            high_watermark,
        } => tally.record(
            &topic,
            partition,
            messages.iter().map(|m| m.key.as_deref()),
            next,
            high_watermark,
        ),
        Event::Warning(text) => warn(&text),
        Event::Failed(text) => {
            eprintln!("error: {text} (not read again until the next rebalance)");
        }
    }
}

/// Commits every position that moved, at most [`MAX_COMMIT`] per transaction.
async fn commit(member: &mut GroupMember, tally: &mut Tally) -> Result<(), GroupError> {
    let offsets = tally.to_commit();
    for chunk in offsets.chunks(MAX_COMMIT) {
        member.commit(chunk).await?;
        tally.mark_committed(chunk);
    }
    Ok(())
}

/// True if the member has no live lease (lost, or closed after giving up).
fn is_lost(member: &GroupMember) -> bool {
    member.membership().is_none_or(|m| m.is_lost())
}

/// Leaves the group: revokes the lease, so the owner keys go at once. Never
/// blocks longer than [`LEAVE_TIMEOUT`].
async fn leave(member: GroupMember) {
    if let Err(e) = within(LEAVE_TIMEOUT, member.close()).await {
        warn(&format!(
            "leaving the group failed (the lease expires anyway): {e}"
        ));
    }
}

/// Best-effort leave before joining again after a lost lease. Keep-alive can
/// fail while etcd still holds the lease; revoking it removes the old member
/// and owner keys now instead of up to 10 s later, so they do not conflict
/// with the new member's claims. Never blocks longer than [`LEAVE_TIMEOUT`].
async fn leave_before_rejoin(member: GroupMember, id: &str) {
    if let Err(e) = within(LEAVE_TIMEOUT, member.close()).await {
        warn(&format!(
            "{id}: leaving the old member failed, joining again anyway: {e}"
        ));
    }
}

/// Runs `fut` for at most `limit`; an error or a timeout becomes a message.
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

/// Waits [`RETRY_PAUSE`]; returns `true` if `shutdown` completed first.
async fn pause<F: Future<Output = ()>>(shutdown: &mut Pin<&mut F>) -> bool {
    tokio::select! {
        () = tokio::time::sleep(RETRY_PAUSE) => false,
        () = shutdown.as_mut() => true,
    }
}

fn warn(text: &str) {
    eprintln!("warning: {text}");
}

/// Completes on Ctrl-C or, on Unix, SIGTERM (`docker stop`).
pub async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    () = ctrl_c() => {}
                    _ = term.recv() => {}
                }
            }
            Err(_) => ctrl_c().await,
        }
    }
    #[cfg(not(unix))]
    ctrl_c().await;
}

/// Completes on Ctrl-C; never, if the handler cannot be installed.
async fn ctrl_c() {
    if tokio::signal::ctrl_c().await.is_err() {
        std::future::pending::<()>().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SHORT: Duration = Duration::from_millis(20);

    #[tokio::test]
    async fn within_passes_ok_through() {
        assert_eq!(within(SHORT, async { Ok::<(), String>(()) }).await, Ok(()));
    }

    #[tokio::test]
    async fn within_turns_an_error_into_its_message() {
        let r = within(SHORT, async { Err::<(), _>("lease not found") }).await;
        assert_eq!(r, Err("lease not found".to_owned()));
    }

    #[tokio::test]
    async fn within_gives_up_on_a_hung_leave() {
        let hung = std::future::pending::<Result<(), String>>();
        let r = tokio::time::timeout(Duration::from_secs(2), within(SHORT, hung))
            .await
            .expect("within returns after its limit");
        assert!(r.unwrap_err().starts_with("no answer within"));
    }
}
