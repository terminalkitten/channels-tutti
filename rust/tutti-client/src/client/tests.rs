#![allow(clippy::unwrap_used)]

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use tokio::io::DuplexStream;
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_util::codec::{Framed, LengthDelimitedCodec};
use tutti_protocol::{codec, decode, encode, Frame, DEFAULT_MAX_FRAME_LENGTH, PROTOCOL_VERSION};

use super::{Client, Config, Dial, Stream};

type Peer = Framed<DuplexStream, LengthDelimitedCodec>;

fn config() -> Config {
    Config {
        host: "fake".into(),
        expiry: Duration::from_secs(60),
        local_capacity: 100,
        connect_timeout: Duration::from_secs(5),
        heartbeat_ms: None,
        tls: None,
    }
}

/// A client whose every connection is a duplex stream handed to the test.
fn start(cfg: Config, buf: usize) -> (Arc<Client>, mpsc::UnboundedReceiver<Peer>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let dial: Dial = Arc::new(move || {
        let (ours, theirs) = tokio::io::duplex(buf);
        let _ = tx.send(Framed::new(theirs, codec(u32::MAX)));
        Box::pin(async move { Ok(Box::new(ours) as Stream) })
    });
    (Client::start_with(cfg, dial), rx)
}

async fn send(peer: &mut Peer, frame: &Frame) {
    peer.send(encode(frame)).await.unwrap();
}

async fn recv(peer: &mut Peer) -> Option<Frame> {
    let body = peer.next().await?.ok()?;
    Some(decode(&body.freeze()).unwrap())
}

async fn accept(
    conns: &mut mpsc::UnboundedReceiver<Peer>,
    heartbeat_ms: u32,
    max_frame_length: u32,
) -> Peer {
    let mut peer = conns.recv().await.unwrap();
    send(
        &mut peer,
        &Frame::Challenge {
            version: PROTOCOL_VERSION,
            nonce: [0; 32],
        },
    )
    .await;
    assert!(matches!(recv(&mut peer).await, Some(Frame::Hello { .. })));
    send(
        &mut peer,
        &Frame::Welcome {
            server_id: "s".into(),
            max_frame_length,
            heartbeat_ms,
        },
    )
    .await;
    peer
}

fn local_id(client: &Client) -> String {
    let name = client.channel_name("specific");
    client.local_id(&name).unwrap().to_owned()
}

#[tokio::test(start_paused = true)]
async fn reads_while_the_broker_is_not_reading() {
    let (client, mut conns) = start(config(), 256);
    let mut peer = accept(&mut conns, 5000, DEFAULT_MAX_FRAME_LENGTH).await;
    client.wait_up().await.unwrap();
    for i in 0..50 {
        let c = client.clone();
        tokio::spawn(async move {
            let _ = c
                .send(format!("ch{i}"), Bytes::from(vec![0; 100]), 1000)
                .await;
        });
    }
    tokio::task::yield_now().await;
    let id = local_id(&client);
    let deliver = Frame::Deliver {
        local_ids: vec![id],
        payload: Bytes::from(vec![1; 100]),
    };
    let flood = async {
        for _ in 0..200 {
            send(&mut peer, &deliver).await;
        }
    };
    timeout(Duration::from_secs(1), flood)
        .await
        .expect("client stopped reading while its writes were blocked");
    while client.stats.delivered.load(Ordering::Relaxed) < 200 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test(start_paused = true)]
async fn blocked_write_ends_the_link() {
    let (client, mut conns) = start(config(), 256);
    let _peer = accept(&mut conns, 1000, DEFAULT_MAX_FRAME_LENGTH).await;
    client.wait_up().await.unwrap();
    for i in 0..50 {
        let c = client.clone();
        tokio::spawn(async move {
            let _ = c
                .send(format!("ch{i}"), Bytes::from(vec![0; 100]), 1000)
                .await;
        });
    }
    timeout(Duration::from_secs(60), conns.recv())
        .await
        .expect("a write that never completes must end the connection")
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn no_heartbeat_timeout_after_a_stall() {
    let (client, mut conns) = start(config(), 64 * 1024);
    let mut peer = accept(&mut conns, 1000, DEFAULT_MAX_FRAME_LENGTH).await;
    client.wait_up().await.unwrap();
    for nonce in 0..20 {
        // A frame is waiting, but the client task hasn't run for 4 heartbeats.
        send(&mut peer, &Frame::Pong { nonce }).await;
        tokio::time::advance(Duration::from_millis(4000)).await;
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
    }
    assert_eq!(client.stats.connects.load(Ordering::Relaxed), 1);
    assert!(conns.try_recv().is_err(), "reconnected after a stall");
}

#[tokio::test(start_paused = true)]
async fn handshake_times_out() {
    let (_client, mut conns) = start(config(), 64 * 1024);
    let _silent = conns.recv().await.unwrap();
    let mut peer = timeout(Duration::from_secs(30), conns.recv())
        .await
        .expect("no CHALLENGE must time out")
        .unwrap();
    send(
        &mut peer,
        &Frame::Challenge {
            version: PROTOCOL_VERSION,
            nonce: [0; 32],
        },
    )
    .await;
    timeout(Duration::from_secs(30), conns.recv())
        .await
        .expect("no WELCOME must time out")
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn silent_broker_times_out() {
    let (client, mut conns) = start(config(), 64 * 1024);
    let _peer = accept(&mut conns, 1000, DEFAULT_MAX_FRAME_LENGTH).await;
    client.wait_up().await.unwrap();
    timeout(Duration::from_secs(10), conns.recv())
        .await
        .expect("a silent broker must time out")
        .unwrap();
}
