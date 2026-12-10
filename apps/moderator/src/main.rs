//! `mk-moderator`: a consumer group on the chat topic that removes bad
//! messages and bans repeat offenders, by writing hide and ban events to a
//! moderation topic. The chat log itself never changes (append-only); the
//! gateway reads the moderation topic and applies it.
//!
//! Settings: the `mk-stats` variables (`MK_BOOTSTRAP`, `MK_ETCD_ENDPOINTS`,
//! `MK_GROUP`, `MK_TOPICS`, `STATS_INTERVAL_SECS` for the commit interval),
//! plus `MOD_TOPIC` (default `moderation`), `MOD_WORDS` and `MOD_STRIKES`.

mod app;
mod rules;

use std::process::ExitCode;

use mk_stats::config::Config;

#[tokio::main]
async fn main() -> ExitCode {
    let result = async {
        // Its own group by default: joining `stats` would take partitions from
        // the stats members.
        let config = Config::from_lookup(|name| {
            std::env::var(name)
                .ok()
                .or_else(|| (name == "MK_GROUP").then(|| "moderation".to_owned()))
        })?;
        let rules = rules::Rules::from_env()?;
        let events_topic = std::env::var("MOD_TOPIC")
            .ok()
            .filter(|t| !t.trim().is_empty())
            .unwrap_or_else(|| "moderation".into());
        println!(
            "mk-moderator: group {} on {:?}, {} strikes, events to {events_topic}",
            config.group, config.topics, rules.strikes
        );
        let moderator = app::Moderator {
            rules,
            strikes: rules::Strikes::default(),
            producer: app::producer(&config).await?,
            events_topic,
        };
        app::run_until(config, moderator, mk_stats::app::shutdown_signal()).await
    }
    .await;
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("mk-moderator: {e}");
            ExitCode::FAILURE
        }
    }
}
