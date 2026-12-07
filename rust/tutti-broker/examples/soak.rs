//! Soak client: N raw clients send random valid frames to a broker for a while.
//!
//! cargo run --release -p tutti-broker --example soak -- <socket> [clients] [seconds]
//! `just soak` runs it against a release broker and reports the broker's RSS.

use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use tokio::net::UnixStream;
use tokio_util::codec::Framed;
use tutti_protocol::{codec, decode, encode, Frame, PROTOCOL_VERSION};

const CHANNELS: &[&str] = &["q0", "q1", "q2", "q3"];
const GROUPS: &[&str] = &["g0", "g1", "g2"];

/// xorshift64: good enough to pick random frames, no dependency.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn pick<'a>(&mut self, items: &[&'a str]) -> &'a str {
        items[(self.next() % items.len() as u64) as usize]
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let socket = args
        .next()
        .ok_or("usage: soak <socket> [clients] [seconds]")?;
    let clients: usize = args.next().map_or(Ok(50), |s| s.parse())?;
    let seconds: u64 = args.next().map_or(Ok(60), |s| s.parse())?;
    let deadline = Instant::now() + Duration::from_secs(seconds);

    let mut tasks = Vec::new();
    for i in 0..clients {
        let socket = socket.clone();
        tasks.push(tokio::spawn(async move {
            client(&socket, i, clients, deadline).await
        }));
    }
    let mut frames = 0u64;
    for task in tasks {
        frames += task.await??;
    }
    println!("{clients} clients sent {frames} frames in {seconds} s");
    Ok(())
}

async fn client(socket: &str, i: usize, clients: usize, deadline: Instant) -> Result<u64, String> {
    let stream = UnixStream::connect(socket)
        .await
        .map_err(|e| e.to_string())?;
    let (mut tx, mut rx) = Framed::new(stream, codec(1 << 20)).split();
    let proc_key = format!("specific.soak{i}!");
    rx.next()
        .await
        .ok_or("no CHALLENGE")?
        .map_err(|e| e.to_string())?;
    let hello = Frame::Hello {
        version: PROTOCOL_VERSION,
        proc_key: proc_key.clone(),
        auth: Bytes::new(),
    };
    tx.send(encode(&hello)).await.map_err(|e| e.to_string())?;
    let welcome = rx
        .next()
        .await
        .ok_or("closed")?
        .map_err(|e| e.to_string())?;
    if !matches!(decode(&welcome.freeze()), Ok(Frame::Welcome { .. })) {
        return Err(format!("client {i}: handshake failed"));
    }
    // Drain everything the broker sends; a GOODBYE means something went wrong.
    let reader = tokio::spawn(async move {
        while let Some(Ok(body)) = rx.next().await {
            if let Ok(Frame::Goodbye { reason }) = decode(&body.freeze()) {
                return Err(format!("GOODBYE {reason}"));
            }
        }
        Ok(())
    });

    let mut rng = Rng(0x9e37_79b9_7f4a_7c15 ^ (i as u64 + 1));
    let payload = Bytes::from(vec![0xab; 256]);
    let mut sent = 0u64;
    while Instant::now() < deadline {
        let req_id = sent as u32;
        let local = format!(
            "specific.soak{}!c{}",
            rng.next() % clients as u64,
            rng.next() % 4
        );
        let frame = match rng.next() % 9 {
            0 | 1 => Frame::Send {
                req_id,
                channel: rng.pick(CHANNELS).into(),
                ttl_ms: 1000,
                payload: payload.clone(),
            },
            2 => Frame::Send {
                req_id,
                channel: local,
                ttl_ms: 1000,
                payload: payload.clone(),
            },
            3 => Frame::Recv {
                req_id,
                channel: rng.pick(CHANNELS).into(),
            },
            4 => Frame::RecvCancel {
                req_id: req_id.wrapping_sub(1),
            },
            5 => Frame::GroupAdd {
                req_id,
                group: rng.pick(GROUPS).into(),
                channel: local,
            },
            6 => Frame::GroupDiscard {
                req_id,
                group: rng.pick(GROUPS).into(),
                channel: local,
            },
            7 => Frame::GroupSend {
                req_id,
                group: rng.pick(GROUPS).into(),
                ttl_ms: 1000,
                payload: payload.clone(),
            },
            _ => Frame::Ping { nonce: sent },
        };
        tx.send(encode(&frame)).await.map_err(|e| e.to_string())?;
        sent += 1;
        if sent.is_multiple_of(64) {
            tokio::task::yield_now().await;
        }
    }
    drop(tx);
    reader.abort();
    match reader.await {
        Ok(Err(e)) => Err(format!("client {i}: {e}")),
        _ => Ok(sent),
    }
}
