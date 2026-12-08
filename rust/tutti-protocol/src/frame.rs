//! Frames and their hand-written msgpack encoding (`docs/reference/protocol.md`).

use bytes::Bytes;
use rmp::{decode as rd, encode as wr};

use crate::{DecodeError, ErrorCode, NONCE_LEN};

/// Opcodes, the first element of every frame.
pub mod op {
    /// Client: open a session.
    pub const HELLO: u8 = 0x01;
    /// Client: send to a channel.
    pub const SEND: u8 = 0x02;
    /// Client: receive from a normal channel.
    pub const RECV: u8 = 0x03;
    /// Client: cancel a waiting RECV.
    pub const RECV_CANCEL: u8 = 0x04;
    /// Client: add a channel to a group.
    pub const GROUP_ADD: u8 = 0x05;
    /// Client: remove a channel from a group.
    pub const GROUP_DISCARD: u8 = 0x06;
    /// Client: send to every channel in a group.
    pub const GROUP_SEND: u8 = 0x07;
    /// Client: drop all state.
    pub const FLUSH: u8 = 0x08;
    /// Client: heartbeat.
    pub const PING: u8 = 0x09;
    /// Broker: first frame on a connection.
    pub const CHALLENGE: u8 = 0x80;
    /// Broker: HELLO accepted.
    pub const WELCOME: u8 = 0x81;
    /// Broker: request done.
    pub const OK: u8 = 0x82;
    /// Broker: request failed.
    pub const ERR: u8 = 0x83;
    /// Broker: messages for local (specific) channels.
    pub const DELIVER: u8 = 0x84;
    /// Broker: a message for a RECV.
    pub const RECV_RESULT: u8 = 0x85;
    /// Broker: heartbeat reply.
    pub const PONG: u8 = 0x86;
    /// Broker: closing the connection.
    pub const GOODBYE: u8 = 0x87;

    /// The opcode's lowercase name, or `unknown`.
    pub fn name(op: u8) -> &'static str {
        match op {
            HELLO => "hello",
            SEND => "send",
            RECV => "recv",
            RECV_CANCEL => "recv_cancel",
            GROUP_ADD => "group_add",
            GROUP_DISCARD => "group_discard",
            GROUP_SEND => "group_send",
            FLUSH => "flush",
            PING => "ping",
            CHALLENGE => "challenge",
            WELCOME => "welcome",
            OK => "ok",
            ERR => "err",
            DELIVER => "deliver",
            RECV_RESULT => "recv_result",
            PONG => "pong",
            GOODBYE => "goodbye",
            _ => "unknown",
        }
    }
}

/// A frame, as in the protocol reference. Client frames come first, then broker frames.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Frame {
    /// Opens a session for a process.
    Hello {
        /// Protocol version the client speaks.
        version: u16,
        /// The process key, `token!`.
        proc_key: String,
        /// Credentials; must be empty.
        auth: Bytes,
    },
    /// Sends a message to a channel.
    Send {
        /// Request id, echoed in the reply.
        req_id: u32,
        /// Channel name.
        channel: String,
        /// Message lifetime, in milliseconds.
        ttl_ms: u32,
        /// The message.
        payload: Bytes,
    },
    /// Receives one message from a normal channel, waiting for one if needed.
    Recv {
        /// Request id, echoed in the reply.
        req_id: u32,
        /// Channel name.
        channel: String,
    },
    /// Cancels a waiting RECV.
    RecvCancel {
        /// The RECV's request id.
        req_id: u32,
    },
    /// Adds a channel to a group.
    GroupAdd {
        /// Request id, echoed in the reply.
        req_id: u32,
        /// Group name.
        group: String,
        /// Channel name.
        channel: String,
    },
    /// Removes a channel from a group.
    GroupDiscard {
        /// Request id, echoed in the reply.
        req_id: u32,
        /// Group name.
        group: String,
        /// Channel name.
        channel: String,
    },
    /// Sends a message to every channel in a group.
    GroupSend {
        /// Request id, echoed in the reply.
        req_id: u32,
        /// Group name.
        group: String,
        /// Message lifetime, in milliseconds.
        ttl_ms: u32,
        /// The message.
        payload: Bytes,
    },
    /// Clears all queues, groups and waiters.
    Flush {
        /// Request id, echoed in the reply.
        req_id: u32,
    },
    /// Heartbeat.
    Ping {
        /// Echoed in PONG.
        nonce: u64,
    },
    /// The broker's first frame.
    Challenge {
        /// Protocol version the broker speaks.
        version: u16,
        /// Random bytes for authentication.
        nonce: [u8; NONCE_LEN],
    },
    /// HELLO accepted.
    Welcome {
        /// Random per broker run: a new one means the broker restarted.
        server_id: String,
        /// Longest frame body either side may send.
        max_frame_length: u32,
        /// Heartbeat interval, in milliseconds.
        heartbeat_ms: u32,
    },
    /// Request done.
    Ok {
        /// The request's id.
        req_id: u32,
    },
    /// Request failed.
    Err {
        /// The request's id.
        req_id: u32,
        /// What went wrong.
        code: ErrorCode,
        /// Human-readable detail.
        message: String,
    },
    /// A message for local (specific) channels of this process.
    Deliver {
        /// The local ids, the part after `!`.
        local_ids: Vec<String>,
        /// The message.
        payload: Bytes,
    },
    /// A message for a RECV.
    RecvResult {
        /// The RECV's request id.
        req_id: u32,
        /// The message.
        payload: Bytes,
    },
    /// Heartbeat reply.
    Pong {
        /// The PING's nonce.
        nonce: u64,
    },
    /// The broker is closing the connection.
    Goodbye {
        /// Why, one of [`goodbye`](crate::goodbye).
        reason: String,
    },
}

impl Frame {
    /// The frame's opcode, from [`op`].
    pub fn opcode(&self) -> u8 {
        match self {
            Self::Hello { .. } => op::HELLO,
            Self::Send { .. } => op::SEND,
            Self::Recv { .. } => op::RECV,
            Self::RecvCancel { .. } => op::RECV_CANCEL,
            Self::GroupAdd { .. } => op::GROUP_ADD,
            Self::GroupDiscard { .. } => op::GROUP_DISCARD,
            Self::GroupSend { .. } => op::GROUP_SEND,
            Self::Flush { .. } => op::FLUSH,
            Self::Ping { .. } => op::PING,
            Self::Challenge { .. } => op::CHALLENGE,
            Self::Welcome { .. } => op::WELCOME,
            Self::Ok { .. } => op::OK,
            Self::Err { .. } => op::ERR,
            Self::Deliver { .. } => op::DELIVER,
            Self::RecvResult { .. } => op::RECV_RESULT,
            Self::Pong { .. } => op::PONG,
            Self::Goodbye { .. } => op::GOODBYE,
        }
    }
}

fn ok<T, E: std::fmt::Debug>(r: Result<T, E>) {
    r.expect("writing msgpack to a Vec is infallible");
}

struct W(Vec<u8>);

impl W {
    fn new(opcode: u8, fields: u32, extra: usize) -> Self {
        let mut w = Self(Vec::with_capacity(24 + extra));
        ok(wr::write_array_len(&mut w.0, fields + 1));
        w.uint(opcode.into());
        w
    }
    fn uint(&mut self, v: u64) -> &mut Self {
        ok(wr::write_uint(&mut self.0, v));
        self
    }
    fn str(&mut self, s: &str) -> &mut Self {
        ok(wr::write_str(&mut self.0, s));
        self
    }
    fn bin(&mut self, b: &[u8]) -> &mut Self {
        ok(wr::write_bin(&mut self.0, b));
        self
    }
}

/// Encodes a frame body (without the length prefix).
pub fn encode(frame: &Frame) -> Bytes {
    let fields = |n| W::new(frame.opcode(), n, 0);
    let w = match frame {
        Frame::Hello {
            version,
            proc_key,
            auth,
        } => {
            let mut w = W::new(op::HELLO, 3, proc_key.len() + auth.len());
            w.uint((*version).into()).str(proc_key).bin(auth);
            w
        }
        Frame::Send {
            req_id,
            channel,
            ttl_ms,
            payload,
        } => {
            let mut w = W::new(op::SEND, 4, channel.len() + payload.len());
            w.uint((*req_id).into())
                .str(channel)
                .uint((*ttl_ms).into())
                .bin(payload);
            w
        }
        Frame::Recv { req_id, channel } => {
            let mut w = fields(2);
            w.uint((*req_id).into()).str(channel);
            w
        }
        Frame::RecvCancel { req_id } | Frame::Flush { req_id } | Frame::Ok { req_id } => {
            let mut w = fields(1);
            w.uint((*req_id).into());
            w
        }
        Frame::GroupAdd {
            req_id,
            group,
            channel,
        }
        | Frame::GroupDiscard {
            req_id,
            group,
            channel,
        } => {
            let mut w = fields(3);
            w.uint((*req_id).into()).str(group).str(channel);
            w
        }
        Frame::GroupSend {
            req_id,
            group,
            ttl_ms,
            payload,
        } => {
            let mut w = W::new(op::GROUP_SEND, 4, group.len() + payload.len());
            w.uint((*req_id).into())
                .str(group)
                .uint((*ttl_ms).into())
                .bin(payload);
            w
        }
        Frame::Ping { nonce } | Frame::Pong { nonce } => {
            let mut w = fields(1);
            w.uint(*nonce);
            w
        }
        Frame::Challenge { version, nonce } => {
            let mut w = W::new(op::CHALLENGE, 2, NONCE_LEN);
            w.uint((*version).into()).bin(nonce);
            w
        }
        Frame::Welcome {
            server_id,
            max_frame_length,
            heartbeat_ms,
        } => {
            let mut w = fields(3);
            w.str(server_id)
                .uint((*max_frame_length).into())
                .uint((*heartbeat_ms).into());
            w
        }
        Frame::Err {
            req_id,
            code,
            message,
        } => {
            let mut w = fields(3);
            w.uint((*req_id).into())
                .uint(u8::from(*code).into())
                .str(message);
            w
        }
        Frame::Deliver { local_ids, payload } => return encode_deliver(local_ids, payload),
        Frame::RecvResult { req_id, payload } => {
            let mut w = W::new(op::RECV_RESULT, 2, payload.len());
            w.uint((*req_id).into()).bin(payload);
            w
        }
        Frame::Goodbye { reason } => {
            let mut w = fields(1);
            w.str(reason);
            w
        }
    };
    Bytes::from(w.0)
}

/// Encodes a DELIVER frame body from borrowed parts, as `encode(&Frame::Deliver { .. })`.
pub fn encode_deliver<S: AsRef<str>>(local_ids: &[S], payload: &[u8]) -> Bytes {
    let ids_len: usize = local_ids.iter().map(|id| id.as_ref().len() + 2).sum();
    let mut w = W::new(op::DELIVER, 2, ids_len + payload.len());
    ok(wr::write_array_len(&mut w.0, len_u32(local_ids.len())));
    for id in local_ids {
        w.str(id.as_ref());
    }
    w.bin(payload);
    Bytes::from(w.0)
}

/// Length of `encode_deliver(local_ids, payload)` for a payload of `payload_len` bytes,
/// without encoding it.
pub fn deliver_len<S: AsRef<str>>(local_ids: &[S], payload_len: usize) -> usize {
    let array = match local_ids.len() {
        0..=15 => 1,
        16..=0xffff => 3,
        _ => 5,
    };
    let str = |n: usize| {
        n + match n {
            0..=31 => 1,
            32..=0xff => 2,
            0x100..=0xffff => 3,
            _ => 5,
        }
    };
    let bin = payload_len
        + match payload_len {
            0..=0xff => 2,
            0x100..=0xffff => 3,
            _ => 5,
        };
    let ids: usize = local_ids.iter().map(|id| str(id.as_ref().len())).sum();
    // fixarray(3), then DELIVER as uint8 (0xcc 0x84).
    3 + array + ids + bin
}

fn len_u32(n: usize) -> u32 {
    u32::try_from(n).expect("lengths are bounded by max_frame_length")
}

struct R<'a> {
    body: &'a Bytes,
    rest: &'a [u8],
}

const TRUNCATED: DecodeError = DecodeError::Malformed("truncated or wrong type");

impl<'a> R<'a> {
    /// Any msgpack unsigned int that fits `T`, whatever width the sender picked.
    fn int<T: TryFrom<u64>>(&mut self) -> Result<T, DecodeError> {
        let v: u64 = rd::read_int(&mut self.rest).map_err(|_| TRUNCATED)?;
        T::try_from(v).map_err(|_| DecodeError::Malformed("integer out of range"))
    }
    fn take(&mut self, len: u32) -> Result<&'a [u8], DecodeError> {
        let len = len as usize;
        if self.rest.len() < len {
            return Err(TRUNCATED);
        }
        let (head, tail) = self.rest.split_at(len);
        self.rest = tail;
        Ok(head)
    }
    fn str(&mut self) -> Result<String, DecodeError> {
        let len = rd::read_str_len(&mut self.rest).map_err(|_| TRUNCATED)?;
        let raw = self.take(len)?;
        String::from_utf8(raw.to_vec()).map_err(|_| DecodeError::Malformed("invalid UTF-8"))
    }
    fn bin(&mut self) -> Result<Bytes, DecodeError> {
        let len = rd::read_bin_len(&mut self.rest).map_err(|_| TRUNCATED)?;
        let start = self.body.len() - self.rest.len();
        self.take(len)?;
        Ok(self.body.slice(start..start + len as usize))
    }
}

/// The opcode of an encoded frame body, without decoding the rest.
pub fn peek_opcode(body: &[u8]) -> Option<u8> {
    match body {
        [0x91..=0x9f, 0xcc, op, ..] | [0x91..=0x9f, op @ 0x00..=0x7f, ..] => Some(*op),
        _ => None,
    }
}

/// Decodes a frame body (without the length prefix).
pub fn decode(body: &Bytes) -> Result<Frame, DecodeError> {
    let mut r = R { body, rest: body };
    let len =
        rd::read_array_len(&mut r.rest).map_err(|_| DecodeError::Malformed("not an array"))?;
    if len == 0 {
        return Err(DecodeError::Malformed("empty array"));
    }
    let opcode: u64 = r.int().map_err(|_| DecodeError::Malformed("bad opcode"))?;
    let fields = len - 1;
    let expect = |n: u32| {
        if fields == n {
            Ok(())
        } else {
            Err(DecodeError::Malformed("wrong field count"))
        }
    };
    let frame = match u8::try_from(opcode).unwrap_or(0) {
        op::HELLO => {
            expect(3)?;
            Frame::Hello {
                version: r.int()?,
                proc_key: r.str()?,
                auth: r.bin()?,
            }
        }
        op::SEND => {
            expect(4)?;
            Frame::Send {
                req_id: r.int()?,
                channel: r.str()?,
                ttl_ms: r.int()?,
                payload: r.bin()?,
            }
        }
        op::RECV => {
            expect(2)?;
            Frame::Recv {
                req_id: r.int()?,
                channel: r.str()?,
            }
        }
        op::RECV_CANCEL => {
            expect(1)?;
            Frame::RecvCancel { req_id: r.int()? }
        }
        op::GROUP_ADD => {
            expect(3)?;
            Frame::GroupAdd {
                req_id: r.int()?,
                group: r.str()?,
                channel: r.str()?,
            }
        }
        op::GROUP_DISCARD => {
            expect(3)?;
            Frame::GroupDiscard {
                req_id: r.int()?,
                group: r.str()?,
                channel: r.str()?,
            }
        }
        op::GROUP_SEND => {
            expect(4)?;
            Frame::GroupSend {
                req_id: r.int()?,
                group: r.str()?,
                ttl_ms: r.int()?,
                payload: r.bin()?,
            }
        }
        op::FLUSH => {
            expect(1)?;
            Frame::Flush { req_id: r.int()? }
        }
        op::PING => {
            expect(1)?;
            Frame::Ping { nonce: r.int()? }
        }
        op::CHALLENGE => {
            expect(2)?;
            let version = r.int()?;
            let nonce = r.bin()?;
            let nonce = nonce[..]
                .try_into()
                .map_err(|_| DecodeError::Malformed("nonce must be 32 bytes"))?;
            Frame::Challenge { version, nonce }
        }
        op::WELCOME => {
            expect(3)?;
            Frame::Welcome {
                server_id: r.str()?,
                max_frame_length: r.int()?,
                heartbeat_ms: r.int()?,
            }
        }
        op::OK => {
            expect(1)?;
            Frame::Ok { req_id: r.int()? }
        }
        op::ERR => {
            expect(3)?;
            let req_id = r.int()?;
            let code = ErrorCode::try_from(r.int::<u8>()?)
                .map_err(|_| DecodeError::Malformed("unknown error code"))?;
            Frame::Err {
                req_id,
                code,
                message: r.str()?,
            }
        }
        op::DELIVER => {
            expect(2)?;
            let n = rd::read_array_len(&mut r.rest).map_err(|_| TRUNCATED)?;
            let mut local_ids = Vec::with_capacity((n as usize).min(r.rest.len()));
            for _ in 0..n {
                local_ids.push(r.str()?);
            }
            Frame::Deliver {
                local_ids,
                payload: r.bin()?,
            }
        }
        op::RECV_RESULT => {
            expect(2)?;
            Frame::RecvResult {
                req_id: r.int()?,
                payload: r.bin()?,
            }
        }
        op::PONG => {
            expect(1)?;
            Frame::Pong { nonce: r.int()? }
        }
        op::GOODBYE => {
            expect(1)?;
            Frame::Goodbye { reason: r.str()? }
        }
        _ => {
            let req_id = if fields >= 1 { r.int().ok() } else { None };
            return Err(DecodeError::UnknownOpcode { opcode, req_id });
        }
    };
    if !r.rest.is_empty() {
        return Err(DecodeError::Malformed("trailing bytes"));
    }
    Ok(frame)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn roundtrip(frame: Frame) {
        let body = encode(&frame);
        assert_eq!(decode(&body), Ok(frame));
    }

    #[test]
    fn peek_opcode_matches_every_frame() {
        let frames = [
            Frame::Ping { nonce: 1 },
            Frame::Ok { req_id: 7 },
            Frame::Goodbye { reason: "x".into() },
        ];
        for frame in frames {
            assert_eq!(peek_opcode(&encode(&frame)), Some(frame.opcode()));
        }
        assert_eq!(peek_opcode(b""), None);
    }

    #[test]
    fn opcode_0x80_and_up_is_a_uint8() {
        // 0x80+ doesn't fit a positive fixint, so it's encoded as uint8 (0xcc).
        let body = encode(&Frame::Ok { req_id: 7 });
        assert_eq!(&body[..], &[0x92, 0xcc, 0x82, 0x07]);
        let body = encode(&Frame::Flush { req_id: 7 });
        assert_eq!(&body[..], &[0x92, 0x08, 0x07]);
    }

    #[test]
    fn payload_is_a_zero_copy_slice() {
        let body = encode(&Frame::RecvResult {
            req_id: 1,
            payload: Bytes::from_static(b"abc"),
        });
        let Ok(Frame::RecvResult { payload, .. }) = decode(&body) else {
            panic!()
        };
        assert_eq!(payload.as_ptr(), body[body.len() - 3..].as_ptr());
    }

    #[test]
    fn rejects_malformed() {
        let cases: &[&[u8]] = &[
            &[],
            &[0x90],
            &[0x91, 0xa1, b'x'],
            &[0x92, 0x08],
            &[0x93, 0x08, 0x01, 0x02],
            &[0x92, 0x08, 0x01, 0xc0],
            &[0x92, 0x08, 0xa1, b'x'],
        ];
        for case in cases {
            let body = Bytes::copy_from_slice(case);
            assert!(
                matches!(decode(&body), Err(DecodeError::Malformed(_))),
                "{case:x?}"
            );
        }
    }

    #[test]
    fn unknown_opcode_keeps_req_id() {
        let body = Bytes::from_static(&[0x93, 0x7f, 0x2a, 0xc0]);
        assert_eq!(
            decode(&body),
            Err(DecodeError::UnknownOpcode {
                opcode: 0x7f,
                req_id: Some(42)
            })
        );
        let body = Bytes::from_static(&[0x91, 0x7f]);
        assert_eq!(
            decode(&body),
            Err(DecodeError::UnknownOpcode {
                opcode: 0x7f,
                req_id: None
            })
        );
    }

    #[test]
    fn challenge_nonce_length_is_checked() {
        let mut w = W::new(op::CHALLENGE, 2, 0);
        w.uint(1).bin(&[0; 31]);
        assert!(decode(&Bytes::from(w.0)).is_err());
    }

    fn name() -> impl Strategy<Value = String> {
        "[a-zA-Z0-9._!-]{0,40}"
    }
    fn bytes() -> impl Strategy<Value = Bytes> {
        proptest::collection::vec(any::<u8>(), 0..256).prop_map(Bytes::from)
    }
    fn code() -> impl Strategy<Value = ErrorCode> {
        (1u8..=8).prop_map(|c| ErrorCode::try_from(c).expect("1..=8 are valid"))
    }

    fn frame() -> impl Strategy<Value = Frame> {
        prop_oneof![
            (any::<u16>(), name(), bytes()).prop_map(|(version, proc_key, auth)| Frame::Hello {
                version,
                proc_key,
                auth
            }),
            (any::<u32>(), name(), any::<u32>(), bytes()).prop_map(
                |(req_id, channel, ttl_ms, payload)| {
                    Frame::Send {
                        req_id,
                        channel,
                        ttl_ms,
                        payload,
                    }
                }
            ),
            (any::<u32>(), name()).prop_map(|(req_id, channel)| Frame::Recv { req_id, channel }),
            any::<u32>().prop_map(|req_id| Frame::RecvCancel { req_id }),
            (any::<u32>(), name(), name()).prop_map(|(req_id, group, channel)| Frame::GroupAdd {
                req_id,
                group,
                channel
            }),
            (any::<u32>(), name(), name()).prop_map(|(req_id, group, channel)| {
                Frame::GroupDiscard {
                    req_id,
                    group,
                    channel,
                }
            }),
            (any::<u32>(), name(), any::<u32>(), bytes()).prop_map(
                |(req_id, group, ttl_ms, payload)| {
                    Frame::GroupSend {
                        req_id,
                        group,
                        ttl_ms,
                        payload,
                    }
                }
            ),
            any::<u32>().prop_map(|req_id| Frame::Flush { req_id }),
            any::<u64>().prop_map(|nonce| Frame::Ping { nonce }),
            (any::<u16>(), any::<[u8; NONCE_LEN]>())
                .prop_map(|(version, nonce)| Frame::Challenge { version, nonce }),
            (name(), any::<u32>(), any::<u32>()).prop_map(
                |(server_id, max_frame_length, heartbeat_ms)| {
                    Frame::Welcome {
                        server_id,
                        max_frame_length,
                        heartbeat_ms,
                    }
                }
            ),
            any::<u32>().prop_map(|req_id| Frame::Ok { req_id }),
            (any::<u32>(), code(), ".{0,40}").prop_map(|(req_id, code, message)| Frame::Err {
                req_id,
                code,
                message
            }),
            (proptest::collection::vec(name(), 0..20), bytes())
                .prop_map(|(local_ids, payload)| Frame::Deliver { local_ids, payload }),
            (any::<u32>(), bytes())
                .prop_map(|(req_id, payload)| Frame::RecvResult { req_id, payload }),
            any::<u64>().prop_map(|nonce| Frame::Pong { nonce }),
            ".{0,40}".prop_map(|reason| Frame::Goodbye { reason }),
        ]
    }

    proptest! {
        #[test]
        fn encode_decode_identity(f in frame()) {
            roundtrip(f);
        }

        #[test]
        fn deliver_len_matches_encoding(
            ids in proptest::collection::vec("[a-z]{0,300}", 0..40),
            payload_len in prop_oneof![0usize..300, 65_000usize..70_000],
        ) {
            let payload = vec![0; payload_len];
            prop_assert_eq!(deliver_len(&ids, payload_len), encode_deliver(&ids, &payload).len());
        }

        #[test]
        fn random_bytes_never_panic(raw in proptest::collection::vec(any::<u8>(), 0..512)) {
            let _ = decode(&Bytes::from(raw));
        }

        #[test]
        fn mutated_frames_never_panic(f in frame(), idx in any::<usize>(), byte in any::<u8>()) {
            let mut raw = encode(&f).to_vec();
            let i = idx % raw.len();
            raw[i] = byte;
            let _ = decode(&Bytes::from(raw));
        }
    }
}
