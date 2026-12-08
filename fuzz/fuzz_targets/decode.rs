//! The decoder must never panic on network input, and what it accepts must survive a
//! round trip through the encoder.
#![no_main]

use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
use tutti_protocol::{decode, encode};

fuzz_target!(|data: &[u8]| {
    if let Ok(frame) = decode(&Bytes::copy_from_slice(data)) {
        assert_eq!(decode(&encode(&frame)).ok(), Some(frame));
    }
});
