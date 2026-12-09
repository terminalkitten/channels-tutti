use std::path::PathBuf;

use clap::{Parser, ValueEnum};

/// tutti broker: a fast channel layer backend for Django Channels.
#[derive(Debug, Parser)]
#[command(name = "tutti-broker", version)]
pub struct Config {
    /// Address to listen on, e.g. tcp://127.0.0.1:7100 or unix:///run/tutti.sock (repeatable).
    #[arg(
        long,
        env = "TUTTI_LISTEN",
        value_delimiter = ',',
        default_value = "unix:///run/tutti.sock",
        value_parser = parse_listen
    )]
    pub listen: Vec<Listen>,

    /// File mode for Unix sockets, in octal.
    #[arg(long, env = "TUTTI_UNIX_MODE", default_value = "0600", value_parser = parse_octal)]
    pub unix_mode: u32,

    /// Largest accepted frame, in bytes.
    #[arg(long, env = "TUTTI_MAX_FRAME_LENGTH", default_value_t = tutti_protocol::DEFAULT_MAX_FRAME_LENGTH)]
    pub max_frame_length: u32,

    /// Heartbeat interval announced to clients, in milliseconds.
    #[arg(long, env = "TUTTI_HEARTBEAT_MS", default_value_t = tutti_protocol::DEFAULT_HEARTBEAT_MS,
          value_parser = clap::value_parser!(u32).range(1..))]
    pub heartbeat_ms: u32,

    /// Capacity of normal channels.
    #[arg(long, env = "TUTTI_DEFAULT_CAPACITY", default_value_t = 100)]
    pub default_capacity: usize,

    /// Capacity of normal channels matching a glob (`*`, `?`, `[seq]`), as
    /// `PATTERN=N`; repeatable, first match wins. Patterns match names on the wire, so
    /// include the layer's prefix: `asgi.http.request=200`.
    #[arg(long = "capacity", env = "TUTTI_CAPACITY", value_delimiter = ',', value_parser = parse_capacity)]
    pub capacity: Vec<(String, usize)>,

    /// Group membership expiry, in seconds.
    #[arg(long, env = "TUTTI_GROUP_EXPIRY", default_value_t = 86400)]
    pub group_expiry: u64,

    /// How long messages for a disconnected process are kept for it to reconnect, in
    /// milliseconds (0 turns the grace buffer off).
    #[arg(long, env = "TUTTI_GRACE_MS", default_value_t = 5000)]
    pub grace_ms: u64,

    /// Most payload bytes kept per disconnected process; the oldest go first.
    #[arg(long, env = "TUTTI_GRACE_MAX_BYTES", default_value_t = 16 << 20)]
    pub grace_max_bytes: usize,

    /// Outbound queue per connection, in frames; DELIVERs to a full one are dropped.
    #[arg(long, env = "TUTTI_OUTBOUND_CAPACITY", default_value_t = 10_000,
          value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..))]
    pub outbound_capacity: usize,

    /// Most members per group; GROUP_ADD beyond it fails with `limit_exceeded`.
    #[arg(long, env = "TUTTI_MAX_MEMBERS_PER_GROUP", default_value_t = 100_000)]
    pub max_members_per_group: usize,

    /// Most group memberships one process may add, across reconnects; beyond it,
    /// `limit_exceeded`.
    #[arg(long, env = "TUTTI_MAX_GROUPS_PER_CONN", default_value_t = 100_000)]
    pub max_groups_per_conn: usize,

    /// Bytes buffered across all channels and grace buffers (payload, name and 64 bytes
    /// per message); a SEND beyond it fails with `limit_exceeded`.
    #[arg(long, env = "TUTTI_MAX_QUEUED_BYTES", default_value_t = 512 << 20)]
    pub max_queued_bytes: usize,

    /// Most open connections; more are closed as soon as they're accepted.
    #[arg(long, env = "TUTTI_MAX_CONNECTIONS", default_value_t = 10_000,
          value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..))]
    pub max_connections: usize,

    /// Most RECVs one connection may have waiting; beyond it, `limit_exceeded`.
    #[arg(long, env = "TUTTI_MAX_RECV_WAITERS", default_value_t = 10_000)]
    pub max_recv_waiters: usize,

    /// Longest message TTL, in seconds; longer TTLs from clients are cut to it.
    #[arg(long, env = "TUTTI_MAX_TTL", default_value_t = 86400,
          value_parser = clap::value_parser!(u64).range(1..))]
    pub max_ttl: u64,

    /// Serve Prometheus metrics over HTTP on this address, e.g. 127.0.0.1:9100.
    #[arg(long, env = "TUTTI_METRICS_LISTEN")]
    pub metrics_listen: Option<String>,

    /// Log format.
    #[arg(long, env = "TUTTI_LOG_FORMAT", value_enum, default_value_t = LogFormat::Text)]
    pub log_format: LogFormat,

    /// TLS certificate chain (PEM) for TCP listeners. Needs `--tls-key`.
    #[arg(long, env = "TUTTI_TLS_CERT", requires = "tls_key")]
    pub tls_cert: Option<std::path::PathBuf>,

    /// TLS private key (PEM) for TCP listeners.
    #[arg(long, env = "TUTTI_TLS_KEY", requires = "tls_cert")]
    pub tls_key: Option<std::path::PathBuf>,

    /// CA bundle (PEM) that client certificates must chain to: turns on mTLS.
    #[arg(long, env = "TUTTI_TLS_CLIENT_CA", requires = "tls_cert")]
    pub tls_client_ca: Option<std::path::PathBuf>,

    /// Reject FLUSH requests.
    #[arg(long, env = "TUTTI_DISABLE_FLUSH")]
    pub disable_flush: bool,

    /// Keep queued messages and group memberships in this directory, so they survive
    /// a restart.
    #[arg(long, env = "TUTTI_PERSIST")]
    pub persist: Option<PathBuf>,

    /// When `--persist` fsyncs its log: `everysec`, or `no` to leave it to the OS.
    #[arg(long, env = "TUTTI_PERSIST_FSYNC", value_enum, default_value_t = Fsync::Everysec)]
    pub persist_fsync: Fsync,

    /// Log bytes `--persist` may have waiting for the disk; beyond it, a SEND that would
    /// queue fails with `limit_exceeded`.
    #[arg(long, env = "TUTTI_PERSIST_MAX_PENDING", default_value_t = 64 << 20)]
    pub persist_max_pending: usize,
}

/// A `--listen` address.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Listen {
    /// `tcp://host:port`
    Tcp(String),
    /// `unix:///path`
    Unix(PathBuf),
}

/// When `--persist` fsyncs its log.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Fsync {
    /// Once a second: a power loss loses at most about a second.
    Everysec,
    /// Only at shutdown; the OS writes the rest when it chooses.
    No,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum LogFormat {
    Text,
    Json,
}

fn parse_listen(s: &str) -> Result<Listen, String> {
    if let Some(addr) = s.strip_prefix("tcp://") {
        Ok(Listen::Tcp(addr.to_owned()))
    } else if let Some(path) = s.strip_prefix("unix://") {
        Ok(Listen::Unix(path.into()))
    } else {
        Err("expected tcp://host:port or unix:///path".into())
    }
}

fn parse_capacity(s: &str) -> Result<(String, usize), String> {
    let (pattern, n) = s.rsplit_once('=').ok_or("expected PATTERN=N")?;
    let n = n.parse().map_err(|e| format!("capacity {n:?}: {e}"))?;
    Ok((pattern.to_owned(), n))
}

fn parse_octal(s: &str) -> Result<u32, String> {
    u32::from_str_radix(s.trim_start_matches("0o"), 8).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults() {
        let c = Config::try_parse_from(["tutti-broker"]).unwrap();
        assert_eq!(c.listen, [Listen::Unix("/run/tutti.sock".into())]);
        assert_eq!(c.log_format, LogFormat::Text);
        assert_eq!(c.unix_mode, 0o600);
        assert!(!c.disable_flush);
        assert_eq!(c.persist, None);
        assert_eq!(c.persist_fsync, Fsync::Everysec);
    }

    #[test]
    fn repeatable_listen_and_octal_mode() {
        let c = Config::try_parse_from([
            "tutti-broker",
            "--listen",
            "tcp://127.0.0.1:7100",
            "--listen",
            "unix:///tmp/t.sock",
            "--unix-mode",
            "0660",
            "--capacity",
            "asgi.http.*=200",
            "--capacity",
            "a=b=3",
        ])
        .unwrap();
        assert_eq!(c.capacity, [("asgi.http.*".into(), 200), ("a=b".into(), 3)]);
        assert_eq!(
            c.listen,
            [
                Listen::Tcp("127.0.0.1:7100".into()),
                Listen::Unix("/tmp/t.sock".into())
            ]
        );
        assert_eq!(c.unix_mode, 0o660);
    }

    #[test]
    fn listen_needs_a_scheme_and_log_format_a_known_name() {
        for args in [
            ["tutti-broker", "--listen", "127.0.0.1:7100"],
            ["tutti-broker", "--log-format", "xml"],
        ] {
            assert!(Config::try_parse_from(args).is_err(), "{args:?}");
        }
    }

    #[test]
    fn zero_heartbeat_or_outbound_capacity_is_refused() {
        for flag in ["--heartbeat-ms", "--outbound-capacity"] {
            assert!(
                Config::try_parse_from(["tutti-broker", flag, "0"]).is_err(),
                "{flag}"
            );
            assert!(
                Config::try_parse_from(["tutti-broker", flag, "1"]).is_ok(),
                "{flag}"
            );
        }
    }

    #[test]
    fn cli_is_valid() {
        use clap::CommandFactory;
        Config::command().debug_assert();
    }
}
