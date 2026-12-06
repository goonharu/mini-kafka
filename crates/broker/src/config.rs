//! Broker settings: command-line flags, each with an environment-variable
//! fallback (a flag wins over its variable).
//!
//! | Flag | Env var | Default |
//! |---|---|---|
//! | `--broker-id` | `MK_BROKER_ID` | required |
//! | `--bind-addr` | `MK_BIND_ADDR` | `127.0.0.1:9092` |
//! | `--advertised-addr` | `MK_ADVERTISED_ADDR` | the bind address |
//! | `--etcd-endpoints` | `MK_ETCD_ENDPOINTS` | `127.0.0.1:2379` |
//! | `--data-dir` | `MK_DATA_DIR` | required |
//!
//! The advertised address is what other machines use to reach this broker
//! (D12, etcd-keys.md §3). It must name a real host, so a wildcard bind such
//! as `0.0.0.0:9092` needs an explicit `--advertised-addr`.

use std::net::SocketAddr;
use std::path::PathBuf;

use clap::Parser;

use crate::error::{BrokerError, Result};

/// Command-line and environment settings, as parsed (before [`Args::into_config`]).
#[derive(Debug, Clone, Parser)]
#[command(name = "mk-broker", about = "Mini Kafka broker", version)]
pub struct Args {
    /// This broker's id: 0 or more, unique in the cluster, fixed for its data dir.
    #[arg(long, env = "MK_BROKER_ID", value_parser = clap::value_parser!(i32).range(0..))]
    pub broker_id: i32,

    /// Address the TCP listener binds to.
    #[arg(long, env = "MK_BIND_ADDR", default_value = "127.0.0.1:9092")]
    pub bind_addr: SocketAddr,

    /// `host:port` clients use to reach this broker, registered in etcd.
    /// Defaults to the bind address; required when binding a wildcard address.
    #[arg(long, env = "MK_ADVERTISED_ADDR")]
    pub advertised_addr: Option<String>,

    /// etcd endpoints, comma-separated.
    #[arg(
        long,
        env = "MK_ETCD_ENDPOINTS",
        value_delimiter = ',',
        default_value = "127.0.0.1:2379"
    )]
    pub etcd_endpoints: Vec<String>,

    /// Directory holding `broker.id` and every partition log of this broker.
    #[arg(long, env = "MK_DATA_DIR")]
    pub data_dir: PathBuf,
}

/// Checked broker settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// This broker's id (0 or more).
    pub broker_id: i32,
    /// Address the TCP listener binds to.
    pub bind_addr: SocketAddr,
    /// `host:port` registered in etcd; never a wildcard address.
    pub advertised_addr: String,
    /// etcd endpoints (at least one).
    pub etcd_endpoints: Vec<String>,
    /// Directory holding `broker.id` and the partition logs.
    pub data_dir: PathBuf,
}

impl Args {
    /// Checks the settings and fills in the advertised address.
    ///
    /// Fails with `Config` if the advertised address is missing while the
    /// bind address is a wildcard, is not `host:port`, or names a wildcard
    /// host; or if no etcd endpoint is given.
    pub fn into_config(self) -> Result<Config> {
        let advertised_addr = match self.advertised_addr {
            Some(addr) => addr.trim().to_owned(),
            None if self.bind_addr.ip().is_unspecified() => {
                return Err(BrokerError::Config(format!(
                    "bind address {} is a wildcard; set --advertised-addr (MK_ADVERTISED_ADDR) \
                     to the host:port other machines use",
                    self.bind_addr
                )));
            }
            None => self.bind_addr.to_string(),
        };
        check_advertised_addr(&advertised_addr)?;

        let etcd_endpoints: Vec<String> = self
            .etcd_endpoints
            .into_iter()
            .map(|e| e.trim().to_owned())
            .filter(|e| !e.is_empty())
            .collect();
        if etcd_endpoints.is_empty() {
            return Err(BrokerError::Config("no etcd endpoint given".into()));
        }

        Ok(Config {
            broker_id: self.broker_id,
            bind_addr: self.bind_addr,
            advertised_addr,
            etcd_endpoints,
            data_dir: self.data_dir,
        })
    }
}

/// Checks that `addr` is `host:port` with a non-zero port and a host other
/// machines can connect to (not `0.0.0.0` or `::`). IPv6 hosts are written
/// in brackets: `[fd00::1]:9092`.
pub fn check_advertised_addr(addr: &str) -> Result<()> {
    let fail = |why: &str| {
        Err(BrokerError::Config(format!(
            "advertised address {addr:?}: {why}"
        )))
    };
    let Some((host, port)) = addr.rsplit_once(':') else {
        return fail("expected host:port");
    };
    match port.parse::<u16>() {
        Ok(0) | Err(_) => return fail("port must be 1-65535"),
        Ok(_) => {}
    }
    let bare = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host);
    if bare.is_empty() {
        return fail("empty host");
    }
    if bare.contains(':') && bare.len() == host.len() {
        return fail("an IPv6 host must be in brackets, e.g. [fd00::1]:9092");
    }
    if bare.chars().any(|c| c.is_whitespace() || c == '/') {
        return fail("host contains a space or '/'");
    }
    if let Ok(ip) = bare.parse::<std::net::IpAddr>()
        && ip.is_unspecified()
    {
        return fail("a wildcard address cannot be reached; use this machine's host name or IP");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> std::result::Result<Args, clap::Error> {
        Args::try_parse_from(std::iter::once("mk-broker").chain(args.iter().copied()))
    }

    #[test]
    fn flags_parse_with_defaults() {
        let args = parse(&["--broker-id", "2", "--data-dir", "/tmp/b2"]).unwrap();
        let config = args.into_config().unwrap();
        assert_eq!(
            config,
            Config {
                broker_id: 2,
                bind_addr: "127.0.0.1:9092".parse().unwrap(),
                advertised_addr: "127.0.0.1:9092".into(),
                etcd_endpoints: vec!["127.0.0.1:2379".into()],
                data_dir: "/tmp/b2".into(),
            }
        );
    }

    #[test]
    fn all_flags_and_endpoint_list() {
        let args = parse(&[
            "--broker-id",
            "0",
            "--bind-addr",
            "0.0.0.0:9093",
            "--advertised-addr",
            "broker1:9093",
            "--etcd-endpoints",
            "etcd1:2379, etcd2:2379,",
            "--data-dir",
            "data",
        ])
        .unwrap();
        let config = args.into_config().unwrap();
        assert_eq!(config.advertised_addr, "broker1:9093");
        assert_eq!(config.etcd_endpoints, ["etcd1:2379", "etcd2:2379"]);
    }

    #[test]
    fn broker_id_must_be_non_negative() {
        assert!(parse(&["--broker-id", "-1", "--data-dir", "d"]).is_err());
        assert!(parse(&["--data-dir", "d"]).is_err());
    }

    #[test]
    fn wildcard_bind_needs_advertised_addr() {
        let args = parse(&[
            "--broker-id",
            "1",
            "--bind-addr",
            "0.0.0.0:9092",
            "--data-dir",
            "d",
        ])
        .unwrap();
        assert!(matches!(args.into_config(), Err(BrokerError::Config(_))));
    }

    #[test]
    fn advertised_addr_checks() {
        for ok in [
            "broker1:9092",
            "192.168.1.20:9092",
            "[fd00::1]:9092",
            "localhost:1",
        ] {
            check_advertised_addr(ok).unwrap();
        }
        for bad in [
            "broker1",
            "broker1:0",
            "broker1:70000",
            ":9092",
            "0.0.0.0:9092",
            "[::]:9092",
            "fd00::1:9092",
            "a b:9092",
            "[]:9092",
        ] {
            assert!(check_advertised_addr(bad).is_err(), "{bad}");
        }
    }
}
