use clap::Parser;

/// Tutti broker: a fast channel layer backend for Django Channels.
#[derive(Debug, Parser)]
#[command(name = "tutti-broker", version)]
pub struct Config {
    /// Address to listen on, e.g. tcp://127.0.0.1:7100 or unix:///run/tutti.sock (repeatable).
    #[arg(
        long,
        env = "TUTTI_LISTEN",
        value_delimiter = ',',
        default_value = "unix:///run/tutti.sock"
    )]
    pub listen: Vec<String>,

    /// File mode for Unix sockets, in octal.
    #[arg(long, env = "TUTTI_UNIX_MODE", default_value = "0600", value_parser = parse_octal)]
    pub unix_mode: u32,

    /// Largest accepted frame, in bytes.
    #[arg(long, env = "TUTTI_MAX_FRAME_LENGTH", default_value_t = tutti_protocol::DEFAULT_MAX_FRAME_LENGTH)]
    pub max_frame_length: u32,

    /// Heartbeat interval announced to clients, in milliseconds.
    #[arg(long, env = "TUTTI_HEARTBEAT_MS", default_value_t = tutti_protocol::DEFAULT_HEARTBEAT_MS)]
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

    /// Reject FLUSH requests.
    #[arg(long, env = "TUTTI_DISABLE_FLUSH")]
    pub disable_flush: bool,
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
        assert_eq!(c.listen, ["unix:///run/tutti.sock"]);
        assert_eq!(c.unix_mode, 0o600);
        assert!(!c.disable_flush);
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
        assert_eq!(c.listen.len(), 2);
        assert_eq!(c.unix_mode, 0o660);
    }

    #[test]
    fn cli_is_valid() {
        use clap::CommandFactory;
        Config::command().debug_assert();
    }
}
