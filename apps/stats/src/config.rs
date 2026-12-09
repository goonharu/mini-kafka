//! Settings from the environment.

use std::time::Duration;

/// How `mk-stats` connects and reports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// Broker addresses to bootstrap metadata from (`MK_BOOTSTRAP`).
    pub bootstrap: Vec<String>,
    /// etcd endpoints for the group (`MK_ETCD_ENDPOINTS`).
    pub etcd_endpoints: Vec<String>,
    /// The consumer group (`MK_GROUP`).
    pub group: String,
    /// Subscribed topics (`MK_TOPICS`).
    pub topics: Vec<String>,
    /// How often counts and lag are printed and offsets committed
    /// (`STATS_INTERVAL_SECS`).
    pub interval: Duration,
}

/// Default for `MK_BOOTSTRAP`, as `mk` uses.
pub const DEFAULT_BOOTSTRAP: &str = "localhost:9092";
/// Default for `MK_ETCD_ENDPOINTS`.
pub const DEFAULT_ETCD: &str = "localhost:2379";
/// Default for `MK_GROUP`.
pub const DEFAULT_GROUP: &str = "stats";
/// Default for `MK_TOPICS`.
pub const DEFAULT_TOPICS: &str = "chat";
/// Default for `STATS_INTERVAL_SECS`.
pub const DEFAULT_INTERVAL_SECS: u64 = 5;

impl Config {
    /// Reads the settings from the process environment.
    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// Reads the settings through `get` (a variable name to its value). An unset
    /// or blank variable takes its default. Names are checked later, when the
    /// member joins (D9).
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let value = |name: &str, default: &str| {
            get(name)
                .filter(|v| !v.trim().is_empty())
                .unwrap_or_else(|| default.to_owned())
        };
        let list = |name: &str, default: &str| -> Result<Vec<String>, String> {
            let items: Vec<String> = value(name, default)
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect();
            if items.is_empty() {
                Err(format!("{name} lists nothing"))
            } else {
                Ok(items)
            }
        };
        let secs_text = value("STATS_INTERVAL_SECS", &DEFAULT_INTERVAL_SECS.to_string());
        let secs: u64 = secs_text
            .trim()
            .parse()
            .ok()
            .filter(|s| *s > 0)
            .ok_or_else(|| {
                format!(
                    "STATS_INTERVAL_SECS must be a whole number of seconds > 0, got {secs_text:?}"
                )
            })?;
        Ok(Config {
            bootstrap: list("MK_BOOTSTRAP", DEFAULT_BOOTSTRAP)?,
            etcd_endpoints: list("MK_ETCD_ENDPOINTS", DEFAULT_ETCD)?,
            group: value("MK_GROUP", DEFAULT_GROUP).trim().to_owned(),
            topics: list("MK_TOPICS", DEFAULT_TOPICS)?,
            interval: Duration::from_secs(secs),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn config(vars: &[(&str, &str)]) -> Result<Config, String> {
        let vars: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        Config::from_lookup(|name| vars.get(name).cloned())
    }

    #[test]
    fn defaults_when_nothing_is_set() {
        let c = config(&[]).unwrap();
        assert_eq!(c.bootstrap, ["localhost:9092"]);
        assert_eq!(c.etcd_endpoints, ["localhost:2379"]);
        assert_eq!(c.group, "stats");
        assert_eq!(c.topics, ["chat"]);
        assert_eq!(c.interval, Duration::from_secs(5));
    }

    #[test]
    fn lists_are_split_on_commas_and_trimmed() {
        let c = config(&[
            (
                "MK_BOOTSTRAP",
                "broker-1:9092, broker-2:9092,,broker-3:9092",
            ),
            ("MK_ETCD_ENDPOINTS", "etcd:2379"),
            ("MK_GROUP", " demo "),
            ("MK_TOPICS", "chat,logs"),
            ("STATS_INTERVAL_SECS", "2"),
        ])
        .unwrap();
        assert_eq!(
            c.bootstrap,
            ["broker-1:9092", "broker-2:9092", "broker-3:9092"]
        );
        assert_eq!(c.etcd_endpoints, ["etcd:2379"]);
        assert_eq!(c.group, "demo");
        assert_eq!(c.topics, ["chat", "logs"]);
        assert_eq!(c.interval, Duration::from_secs(2));
    }

    #[test]
    fn blank_values_take_the_default() {
        let c = config(&[("MK_GROUP", "  "), ("MK_TOPICS", "")]).unwrap();
        assert_eq!(c.group, "stats");
        assert_eq!(c.topics, ["chat"]);
    }

    #[test]
    fn bad_values_are_errors() {
        for bad in ["0", "-1", "x", "1.5"] {
            let err = config(&[("STATS_INTERVAL_SECS", bad)]).unwrap_err();
            assert!(err.contains("STATS_INTERVAL_SECS"), "{bad}: {err}");
        }
        let err = config(&[("MK_TOPICS", " , ")]).unwrap_err();
        assert!(err.contains("MK_TOPICS"), "{err}");
    }

    #[test]
    fn from_env_reads_the_process_environment() {
        // Only checks it runs; the test process may have any of the variables set.
        let _ = Config::from_env();
    }
}
