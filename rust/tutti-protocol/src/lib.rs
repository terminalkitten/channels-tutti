//! Wire protocol for Tutti. See `docs/PROTOCOL.md`, the single source of truth.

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
