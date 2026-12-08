//! `mk produce`: send input lines to a topic.

use std::collections::VecDeque;
use std::fmt;
use std::io::Write;

use mk_client::{Delivery, Producer, Record};
use tokio::io::{AsyncBufRead, AsyncBufReadExt};

use crate::args::ProduceArgs;
use crate::error::CliError;

/// Most records waiting for their ack at once. Past this, reading pauses
/// until the oldest one is acked, so huge inputs do not pile up in memory.
const MAX_PENDING: usize = 10_000;

/// Outcome of one `mk produce` run.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ProduceSummary {
    /// Topic produced to.
    pub topic: String,
    /// Records the broker acked.
    pub sent: usize,
    /// Lines that failed (bad input or delivery error).
    pub failed: usize,
}

impl fmt::Display for ProduceSummary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let noun = if self.sent == 1 { "record" } else { "records" };
        write!(f, "produced {} {noun} to {}", self.sent, self.topic)?;
        if self.failed > 0 {
            write!(f, ", {} failed", self.failed)?;
        }
        Ok(())
    }
}

/// Turns one input line into a record, per `--key`, `--key-separator` and
/// `--partition`.
pub fn record_from_line(args: &ProduceArgs, line: &str) -> Result<Record, String> {
    let (key, value) = match (&args.key, &args.key_separator) {
        (_, Some(sep)) => match line.split_once(sep.as_str()) {
            Some((key, value)) => (Some(key.to_owned()), value.to_owned()),
            None => return Err(format!("no key separator {sep:?} in line")),
        },
        (Some(key), None) => (Some(key.clone()), line.to_owned()),
        (None, None) => (None, line.to_owned()),
    };
    let mut record = Record::new(args.topic.clone(), value);
    if let Some(key) = key {
        record = record.with_key(key);
    }
    if let Some(partition) = args.partition {
        record = record.with_partition(partition);
    }
    Ok(record)
}

/// Sends every line of `input` as a record, then waits for every ack.
///
/// Per-line problems go to `err` and count as failed; the run goes on.
/// With `--verbose`, each acked line's partition and offset go to `out`.
pub async fn run(
    producer: &Producer,
    args: &ProduceArgs,
    input: impl AsyncBufRead + Unpin,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<ProduceSummary, CliError> {
    let mut summary = ProduceSummary {
        topic: args.topic.clone(),
        ..ProduceSummary::default()
    };
    let mut pending: VecDeque<(usize, Delivery)> = VecDeque::new();
    let mut lines = input.lines();
    let mut line_no = 0;
    while let Some(line) = lines.next_line().await? {
        line_no += 1;
        match record_from_line(args, &line) {
            Ok(record) => pending.push_back((line_no, producer.send(record).await?)),
            Err(problem) => {
                writeln!(err, "line {line_no}: {problem}")?;
                summary.failed += 1;
            }
        }
        if pending.len() >= MAX_PENDING
            && let Some((n, delivery)) = pending.pop_front()
        {
            settle(n, delivery, args.verbose, &mut summary, out, err).await?;
        }
    }
    // Send what is batched now instead of after `linger`.
    producer.flush().await?;
    while let Some((n, delivery)) = pending.pop_front() {
        settle(n, delivery, args.verbose, &mut summary, out, err).await?;
    }
    Ok(summary)
}

/// Waits for one record's ack and reports it.
async fn settle(
    line_no: usize,
    delivery: Delivery,
    verbose: bool,
    summary: &mut ProduceSummary,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<(), CliError> {
    match delivery.await {
        Ok(meta) => {
            summary.sent += 1;
            if verbose {
                writeln!(
                    out,
                    "line {line_no}: partition {} offset {}",
                    meta.partition, meta.offset
                )?;
            }
        }
        Err(e) => {
            summary.failed += 1;
            writeln!(err, "line {line_no}: {e}")?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args() -> ProduceArgs {
        ProduceArgs {
            topic: "chat".into(),
            key: None,
            key_separator: None,
            partition: None,
            verbose: false,
        }
    }

    #[test]
    fn plain_line_is_the_value() {
        let r = record_from_line(&args(), "hello world").unwrap();
        assert_eq!(r.topic, "chat");
        assert_eq!(r.value.as_deref(), Some(&b"hello world"[..]));
        assert_eq!(r.key, None);
        assert_eq!(r.partition, None);
    }

    #[test]
    fn fixed_key_and_partition() {
        let a = ProduceArgs {
            key: Some("room-1".into()),
            partition: Some(2),
            ..args()
        };
        let r = record_from_line(&a, "hi").unwrap();
        assert_eq!(r.key.as_deref(), Some(&b"room-1"[..]));
        assert_eq!(r.partition, Some(2));
    }

    #[test]
    fn key_separator_splits_at_the_first_match() {
        let a = ProduceArgs {
            key_separator: Some(":".into()),
            ..args()
        };
        let r = record_from_line(&a, "room-1:hi: there").unwrap();
        assert_eq!(r.key.as_deref(), Some(&b"room-1"[..]));
        assert_eq!(r.value.as_deref(), Some(&b"hi: there"[..]));
        assert!(record_from_line(&a, "no separator").is_err());
    }

    #[test]
    fn empty_line_is_an_empty_value() {
        let r = record_from_line(&args(), "").unwrap();
        assert_eq!(r.value.as_deref(), Some(&b""[..]));
    }

    #[test]
    fn summary_wording() {
        let mut s = ProduceSummary {
            topic: "chat".into(),
            sent: 1,
            failed: 0,
        };
        assert_eq!(s.to_string(), "produced 1 record to chat");
        s.sent = 3;
        s.failed = 2;
        assert_eq!(s.to_string(), "produced 3 records to chat, 2 failed");
    }
}
