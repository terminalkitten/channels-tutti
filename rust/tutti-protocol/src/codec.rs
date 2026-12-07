use std::io;

use tokio_util::codec::{LengthDelimitedCodec, LengthDelimitedCodecError};

/// The frame codec: a 4-byte big-endian length prefix, then the body.
pub fn codec(max_frame_length: u32) -> LengthDelimitedCodec {
    LengthDelimitedCodec::builder()
        .length_field_length(4)
        .big_endian()
        .max_frame_length(max_frame_length as usize)
        .new_codec()
}

/// True when a codec error means the peer sent a frame over `max_frame_length`.
pub fn is_too_large(err: &io::Error) -> bool {
    err.get_ref()
        .is_some_and(|inner| inner.is::<LengthDelimitedCodecError>())
}
