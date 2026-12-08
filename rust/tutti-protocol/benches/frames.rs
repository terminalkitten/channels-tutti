//! Frame encode/decode, and the ADR-010 question: would a fixed binary envelope beat
//! msgpack? `fixed_*` is a sketch of that layout (opcode u8, req_id u32, u16-length
//! strings, u32-length payload), just enough to measure.
#![allow(clippy::unwrap_used)]

use bytes::{Buf, BufMut, Bytes, BytesMut};
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use std::hint::black_box;
use tutti_protocol::{decode, encode, Frame};

fn send(payload: usize) -> Frame {
    Frame::Send {
        req_id: 42,
        channel: "asgi.specific.0123456789abcdef0123456789abcdef!0123456789abcdef".into(),
        ttl_ms: 60_000,
        payload: Bytes::from(vec![7u8; payload]),
    }
}

fn fixed_encode(req_id: u32, channel: &str, ttl_ms: u32, payload: &[u8]) -> Bytes {
    let mut b = BytesMut::with_capacity(15 + channel.len() + payload.len());
    b.put_u8(0x02);
    b.put_u32(req_id);
    b.put_u16(u16::try_from(channel.len()).unwrap());
    b.put_slice(channel.as_bytes());
    b.put_u32(ttl_ms);
    b.put_u32(u32::try_from(payload.len()).unwrap());
    b.put_slice(payload);
    b.freeze()
}

fn fixed_decode(mut b: Bytes) -> (u32, String, u32, Bytes) {
    let _op = b.get_u8();
    let req_id = b.get_u32();
    let len = usize::from(b.get_u16());
    let channel = String::from_utf8(b.split_to(len).to_vec()).unwrap();
    let ttl = b.get_u32();
    let len = b.get_u32() as usize;
    (req_id, channel, ttl, b.split_to(len))
}

fn frames(c: &mut Criterion) {
    let mut g = c.benchmark_group("send_frame");
    for size in [64, 1024, 16 * 1024] {
        let frame = send(size);
        let Frame::Send {
            req_id,
            channel,
            ttl_ms,
            payload,
        } = frame.clone()
        else {
            unreachable!()
        };
        let msgpack = encode(&frame);
        let fixed = fixed_encode(req_id, &channel, ttl_ms, &payload);
        g.throughput(Throughput::Elements(1));
        g.bench_with_input(BenchmarkId::new("msgpack_encode", size), &frame, |b, f| {
            b.iter(|| encode(black_box(f)));
        });
        g.bench_with_input(BenchmarkId::new("fixed_encode", size), &size, |b, _| {
            b.iter(|| fixed_encode(req_id, black_box(&channel), ttl_ms, black_box(&payload)));
        });
        g.bench_with_input(
            BenchmarkId::new("msgpack_decode", size),
            &msgpack,
            |b, m| {
                b.iter(|| decode(black_box(m)).unwrap());
            },
        );
        g.bench_with_input(BenchmarkId::new("fixed_decode", size), &fixed, |b, f| {
            b.iter(|| fixed_decode(black_box(f.clone())));
        });
    }
    g.finish();
}

criterion_group!(benches, frames);
criterion_main!(benches);
