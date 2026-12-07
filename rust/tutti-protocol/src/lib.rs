//! Wire protocol for Tutti. See `docs/PROTOCOL.md`, the single source of truth.

mod codec;
mod error;
mod frame;
pub mod names;

pub use codec::{codec, is_too_large};
pub use error::{DecodeError, ErrorCode};
pub use frame::{decode, encode, Frame};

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
