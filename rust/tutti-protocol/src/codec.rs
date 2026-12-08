use std::{fmt, io};

use bytes::{Bytes, BytesMut};
use tokio_util::codec::{Decoder, Encoder, LengthDelimitedCodec, LengthDelimitedCodecError};

/// Length of the big-endian prefix before every frame body.
pub const LENGTH_PREFIX: usize = 4;

/// The frame codec for `tokio_util::codec::Framed`: a 4-byte big-endian length prefix,
/// then the body. Decodes to bodies for [`decode`](crate::decode), encodes bodies from
/// [`encode`](crate::encode).
#[derive(Debug)]
pub struct FrameCodec(LengthDelimitedCodec);

impl FrameCodec {
    /// A codec refusing bodies longer than `max_frame_length` bytes.
    pub fn new(max_frame_length: usize) -> Self {
        Self(
            LengthDelimitedCodec::builder()
                .length_field_length(LENGTH_PREFIX)
                .big_endian()
                .max_frame_length(max_frame_length)
                .new_codec(),
        )
    }

    /// The longest body it accepts.
    pub fn max_frame_length(&self) -> usize {
        self.0.max_frame_length()
    }

    /// Changes the longest body it accepts, e.g. after WELCOME.
    pub fn set_max_frame_length(&mut self, max_frame_length: usize) {
        self.0.set_max_frame_length(max_frame_length);
    }
}

/// A [`FrameCodec`] for `max_frame_length`.
#[doc(hidden)]
pub fn codec(max_frame_length: u32) -> FrameCodec {
    FrameCodec::new(max_frame_length as usize)
}

impl Decoder for FrameCodec {
    type Item = BytesMut;
    type Error = CodecError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<BytesMut>, CodecError> {
        self.0.decode(src).map_err(CodecError::from)
    }
}

impl Encoder<Bytes> for FrameCodec {
    type Error = CodecError;

    fn encode(&mut self, body: Bytes, dst: &mut BytesMut) -> Result<(), CodecError> {
        self.0.encode(body, dst).map_err(CodecError::from)
    }
}

/// Why [`FrameCodec`] failed.
#[derive(Debug)]
#[non_exhaustive]
pub enum CodecError {
    /// A frame longer than the codec's `max_frame_length`.
    TooLarge,
    /// Reading or writing the stream failed.
    Io(io::Error),
}

impl From<io::Error> for CodecError {
    fn from(err: io::Error) -> Self {
        if err
            .get_ref()
            .is_some_and(|inner| inner.is::<LengthDelimitedCodecError>())
        {
            Self::TooLarge
        } else {
            Self::Io(err)
        }
    }
}

impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLarge => f.write_str("frame longer than max_frame_length"),
            Self::Io(err) => err.fmt(f),
        }
    }
}

impl std::error::Error for CodecError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::TooLarge => None,
            Self::Io(err) => Some(err),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decoding_an_oversized_frame_is_too_large() {
        let mut codec = FrameCodec::new(4);
        let mut src = BytesMut::from(&[0, 0, 0, 5, 1, 2, 3, 4, 5][..]);
        assert!(matches!(codec.decode(&mut src), Err(CodecError::TooLarge)));
    }

    #[test]
    fn encoding_an_oversized_frame_is_too_large() {
        let mut codec = FrameCodec::new(4);
        let body = Bytes::from_static(b"12345");
        let got = codec.encode(body, &mut BytesMut::new());
        assert!(matches!(got, Err(CodecError::TooLarge)));
    }

    #[test]
    fn round_trips_a_body() -> Result<(), CodecError> {
        let mut codec = FrameCodec::new(16);
        let mut buf = BytesMut::new();
        codec.encode(Bytes::from_static(b"body"), &mut buf)?;
        assert_eq!(&buf[..LENGTH_PREFIX], [0, 0, 0, 4]);
        assert_eq!(codec.decode(&mut buf)?.as_deref(), Some(&b"body"[..]));
        Ok(())
    }
}
