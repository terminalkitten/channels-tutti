//! Wire protocol for Tutti. See `docs/PROTOCOL.md`, the single source of truth.

mod codec;
mod error;
mod frame;
pub mod names;

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    #[test]
    fn expiry_rounds_up_to_a_whole_second() {
        let before = Instant::now();
        let deadline = super::expiry_deadline(Duration::from_secs(3));
        let lives = deadline - before;
        assert!(
            lives >= Duration::from_secs(3) && lives <= Duration::from_secs(4),
            "{lives:?}"
        );
    }
}

pub use codec::{codec, is_too_large};
pub use error::{DecodeError, ErrorCode};
pub use frame::{decode, encode, op, peek_opcode, Frame};

/// Current wire protocol version.
pub const PROTOCOL_VERSION: u16 = 1;
/// Oldest protocol version the broker accepts.
pub const MIN_SUPPORTED_VERSION: u16 = 1;
/// Default `max_frame_length` (1 MiB).
pub const DEFAULT_MAX_FRAME_LENGTH: u32 = 1024 * 1024;
/// Default heartbeat interval.
pub const DEFAULT_HEARTBEAT_MS: u32 = 5000;
/// Default TCP port.
pub const DEFAULT_TCP_PORT: u16 = 7100;
/// Length of the CHALLENGE nonce.
pub const NONCE_LEN: usize = 32;

/// When a message sent now with this TTL expires: the first whole Unix second at or after
/// `now + ttl`. channels_redis drops messages whose send time is `<= int(now) - expiry`,
/// so its messages live until that same boundary; matching it keeps expiry identical.
pub fn expiry_deadline(ttl: std::time::Duration) -> std::time::Instant {
    let now = std::time::Instant::now();
    let wall = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64());
    let extra = (wall + ttl.as_secs_f64()).ceil() - wall;
    now + std::time::Duration::from_secs_f64(extra.max(0.0))
}

/// GOODBYE reasons.
pub mod goodbye {
    pub const VERSION: &str = "version";
    pub const UNAUTHORIZED: &str = "unauthorized";
    pub const BAD_PROC_KEY: &str = "bad_proc_key";
    pub const PROC_KEY_IN_USE: &str = "proc_key_in_use";
    pub const TOO_LARGE: &str = "too_large";
    pub const BAD_FRAME: &str = "bad_frame";
    pub const TIMEOUT: &str = "timeout";
    pub const SHUTDOWN: &str = "shutdown";
}
