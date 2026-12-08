//! Wire protocol for tutti: frames, their msgpack encoding, the length-prefixed codec
//! and name validation.
//!
//! The [protocol reference](https://terminalkitten.github.io/channels-tutti/reference/protocol/)
//! is the single source of truth; this crate follows it.
#![warn(missing_docs)]

mod codec;
mod error;
mod frame;
pub mod names;

pub use codec::{codec, CodecError, FrameCodec, LENGTH_PREFIX};
pub use error::{DecodeError, ErrorCode, UnknownErrorCode};
pub use frame::{decode, deliver_len, encode, encode_deliver, op, peek_opcode, Frame};

/// The protocol version this crate speaks.
pub const PROTOCOL_VERSION: u16 = 1;
/// The oldest protocol version a broker accepts.
pub const MIN_SUPPORTED_VERSION: u16 = 1;
/// Default `max_frame_length`, in bytes.
pub const DEFAULT_MAX_FRAME_LENGTH: u32 = 1024 * 1024;
/// Default heartbeat interval, in milliseconds.
pub const DEFAULT_HEARTBEAT_MS: u32 = 5000;
/// Default broker TCP port.
pub const DEFAULT_TCP_PORT: u16 = 7100;
/// Length of the CHALLENGE nonce, in bytes.
pub const NONCE_LEN: usize = 32;

/// When a message sent now with this TTL expires: the first whole Unix second at or after
/// `now + ttl`. channels_redis drops messages whose send time is `<= int(now) - expiry`,
/// so its messages live until that same boundary; matching it keeps expiry identical.
///
/// Shared by the broker and client, not part of the protocol.
#[doc(hidden)]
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
    /// Unsupported protocol version.
    pub const VERSION: &str = "version";
    /// HELLO carried credentials the broker doesn't accept.
    pub const UNAUTHORIZED: &str = "unauthorized";
    /// Invalid process key.
    pub const BAD_PROC_KEY: &str = "bad_proc_key";
    /// The process key is connected, or held by another client identity.
    pub const PROC_KEY_IN_USE: &str = "proc_key_in_use";
    /// A frame over `max_frame_length`.
    pub const TOO_LARGE: &str = "too_large";
    /// A malformed or unexpected frame.
    pub const BAD_FRAME: &str = "bad_frame";
    /// No HELLO, or no traffic for three heartbeats.
    pub const TIMEOUT: &str = "timeout";
    /// The broker is shutting down.
    pub const SHUTDOWN: &str = "shutdown";
}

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
