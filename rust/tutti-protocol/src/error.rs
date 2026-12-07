use std::fmt;

/// ERR codes (`docs/PROTOCOL.md` §4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ErrorCode {
    ChannelFull = 1,
    InvalidName = 2,
    TooLarge = 3,
    Unauthorized = 4,
    BadFrame = 5,
    NotSupported = 6,
    Internal = 7,
    LimitExceeded = 8,
}

impl ErrorCode {
    pub fn from_u8(code: u8) -> Option<Self> {
        Some(match code {
            1 => Self::ChannelFull,
            2 => Self::InvalidName,
            3 => Self::TooLarge,
            4 => Self::Unauthorized,
            5 => Self::BadFrame,
            6 => Self::NotSupported,
            7 => Self::Internal,
            8 => Self::LimitExceeded,
            _ => return None,
        })
    }
}

/// Why a frame body couldn't be decoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodeError {
    /// Not a well-formed frame: wrong types, field count, truncation or trailing bytes.
    Malformed(&'static str),
    /// A well-formed array with an opcode we don't know. `req_id` is set when the
    /// second element is a u32, so the receiver can reply ERR instead of GOODBYE.
    UnknownOpcode { opcode: u64, req_id: Option<u32> },
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Malformed(why) => write!(f, "malformed frame: {why}"),
            Self::UnknownOpcode { opcode, .. } => write!(f, "unknown opcode {opcode:#04x}"),
        }
    }
}

impl std::error::Error for DecodeError {}
