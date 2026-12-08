use std::fmt;

/// ERR codes, as in the protocol reference.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
#[non_exhaustive]
pub enum ErrorCode {
    /// The channel is at capacity.
    ChannelFull = 1,
    /// Invalid channel or group name.
    InvalidName = 2,
    /// Too large.
    TooLarge = 3,
    /// Not allowed.
    Unauthorized = 4,
    /// Malformed or unexpected request.
    BadFrame = 5,
    /// Disabled on this broker, e.g. FLUSH.
    NotSupported = 6,
    /// Broker-side failure.
    Internal = 7,
    /// A broker limit was reached.
    LimitExceeded = 8,
}

impl ErrorCode {
    /// The code's name in the spec, e.g. `channel_full`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ChannelFull => "channel_full",
            Self::InvalidName => "invalid_name",
            Self::TooLarge => "too_large",
            Self::Unauthorized => "unauthorized",
            Self::BadFrame => "bad_frame",
            Self::NotSupported => "not_supported",
            Self::Internal => "internal",
            Self::LimitExceeded => "limit_exceeded",
        }
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl From<ErrorCode> for u8 {
    fn from(code: ErrorCode) -> Self {
        code as u8
    }
}

/// The unknown code, when a byte isn't an [`ErrorCode`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnknownErrorCode(pub u8);

impl fmt::Display for UnknownErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "unknown error code {}", self.0)
    }
}

impl std::error::Error for UnknownErrorCode {}

impl TryFrom<u8> for ErrorCode {
    type Error = UnknownErrorCode;

    fn try_from(code: u8) -> Result<Self, Self::Error> {
        Ok(match code {
            1 => Self::ChannelFull,
            2 => Self::InvalidName,
            3 => Self::TooLarge,
            4 => Self::Unauthorized,
            5 => Self::BadFrame,
            6 => Self::NotSupported,
            7 => Self::Internal,
            8 => Self::LimitExceeded,
            _ => return Err(UnknownErrorCode(code)),
        })
    }
}

/// Why [`decode`](crate::decode) failed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum DecodeError {
    /// Not a well-formed frame: wrong types, field count, truncation or trailing bytes.
    Malformed(&'static str),
    /// A well-formed array with an opcode we don't know. `req_id` is set when the
    /// second element is a u32, so the receiver can reply ERR instead of GOODBYE.
    UnknownOpcode {
        /// The opcode.
        opcode: u64,
        /// The request id, if any.
        req_id: Option<u32>,
    },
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_code_round_trips_through_u8() {
        for byte in 0..=u8::MAX {
            if let Ok(code) = ErrorCode::try_from(byte) {
                assert_eq!(u8::from(code), byte);
            }
        }
    }

    #[test]
    fn codes_outside_one_to_eight_are_unknown() {
        assert_eq!(ErrorCode::try_from(0), Err(UnknownErrorCode(0)));
        assert_eq!(ErrorCode::try_from(9), Err(UnknownErrorCode(9)));
    }

    #[test]
    fn display_is_the_spec_name() {
        assert_eq!(ErrorCode::ChannelFull.to_string(), "channel_full");
        assert_eq!(ErrorCode::LimitExceeded.to_string(), "limit_exceeded");
    }
}
