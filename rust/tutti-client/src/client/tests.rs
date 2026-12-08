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

async fn next_ping(peer: &mut Peer) -> tokio::time::Instant {
    loop {
        if let Some(Frame::Ping { .. }) = recv(peer).await {
            return tokio::time::Instant::now();
        }
    }
}

#[tokio::test(start_paused = true)]
async fn heartbeat_override_never_exceeds_the_brokers() {
    let cfg = Config {
        heartbeat_ms: Some(60_000),
        ..config()
    };
    let (_client, mut conns) = start(cfg, 64 * 1024);
    let mut peer = accept(&mut conns, 1000, DEFAULT_MAX_FRAME_LENGTH).await;
    let first = next_ping(&mut peer).await;
    let second = next_ping(&mut peer).await;
    assert_eq!(second - first, Duration::from_millis(1000));
}

#[tokio::test(start_paused = true)]
async fn zero_heartbeat_is_clamped() {
    let (_client, mut conns) = start(config(), 64 * 1024);
    let mut peer = accept(&mut conns, 0, DEFAULT_MAX_FRAME_LENGTH).await;
    let first = next_ping(&mut peer).await;
    let second = next_ping(&mut peer).await;
    assert_eq!(second - first, super::MIN_HEARTBEAT);
}

#[tokio::test(start_paused = true)]
async fn broker_max_frame_length_is_capped() {
    use tokio::io::AsyncWriteExt;
    let (client, mut conns) = start(config(), 64 * 1024);
    let mut peer = accept(&mut conns, 10_000, u32::MAX).await;
    client.wait_up().await.unwrap();
    assert_eq!(
        client.max_frame_length.load(Ordering::Relaxed),
        super::MAX_FRAME_LENGTH_CEILING
    );
    let over = super::MAX_FRAME_LENGTH_CEILING + 1;
    peer.get_mut().write_all(&over.to_be_bytes()).await.unwrap();
    timeout(Duration::from_secs(1), conns.recv())
        .await
        .expect("an oversized frame must end the connection")
        .unwrap();
}

#[tokio::test]
async fn recv_cancel_survives_a_full_outbound_queue() {
    let (client, mut conns) = start(config(), 256);
    let mut peer = accept(&mut conns, 10_000, DEFAULT_MAX_FRAME_LENGTH).await;
    client.wait_up().await.unwrap();
    let c = client.clone();
    let receive = tokio::spawn(async move { c.receive("q").await });
    while client.pending_count() == 0 {
        tokio::task::yield_now().await;
    }
    for i in 0..super::OUTBOUND_CAPACITY + 2000 {
        let c = client.clone();
        tokio::spawn(async move {
            let _ = c.send(format!("ch{i}"), Bytes::new(), 1000).await;
        });
    }
    // Until the writer is stuck and the queue stays full.
    let mut full_for = 0;
    while full_for < 1000 {
        tokio::task::yield_now().await;
        full_for = if client.out.capacity() == 0 {
            full_for + 1
        } else {
            0
        };
    }
    receive.abort();
    let _ = receive.await;
    let mut recv_id = None;
    let found = timeout(Duration::from_secs(5), async {
        loop {
            match recv(&mut peer).await.unwrap() {
                Frame::Recv { req_id, .. } => recv_id = Some(req_id),
                Frame::RecvCancel { req_id } => return req_id,
                _ => {}
            }
        }
    })
    .await
    .expect("RECV_CANCEL was dropped");
    assert_eq!(Some(found), recv_id);
}

#[tokio::test(start_paused = true)]
async fn unanswered_request_times_out() {
    let (client, mut conns) = start(config(), 64 * 1024);
    let mut peer = accept(&mut conns, 1000, DEFAULT_MAX_FRAME_LENGTH).await;
    tokio::spawn(async move {
        while let Some(frame) = recv(&mut peer).await {
            if let Frame::Ping { nonce } = frame {
                send(&mut peer, &Frame::Pong { nonce }).await;
            }
        }
    });
    let result = timeout(
        super::REQUEST_TIMEOUT * 2,
        client.send("ch".into(), Bytes::new(), 1000),
    )
    .await
    .expect("a request with no reply must time out");
    assert!(matches!(result, Err(super::Error::Connection(_))));
    assert_eq!(client.pending_count(), 0);
}

#[tokio::test]
async fn waiting_receiver_keeps_its_queue() {
    let cfg = Config {
        expiry: Duration::from_millis(100),
        ..config()
    };
    let (client, mut conns) = start(cfg, 64 * 1024);
    let mut peer = accept(&mut conns, 10_000, DEFAULT_MAX_FRAME_LENGTH).await;
    client.wait_up().await.unwrap();
    let name = client.channel_name("specific");
    let c = client.clone();
    let n = name.clone();
    let receive = tokio::spawn(async move { c.receive(&n).await });
    // Past twice the expiry, and a sweep.
    tokio::time::sleep(super::SWEEP_EVERY * 2).await;
    let deliver = Frame::Deliver {
        local_ids: vec![client.local_id(&name).unwrap().to_owned()],
        payload: Bytes::from_static(b"hi"),
    };
    send(&mut peer, &deliver).await;
    let got = timeout(Duration::from_secs(1), receive)
        .await
        .expect("the waiting receiver missed its message");
    assert_eq!(got.unwrap().unwrap(), Bytes::from_static(b"hi"));
}

#[tokio::test(start_paused = true)]
async fn deliver_ignores_local_ids_never_handed_out() {
    let (client, mut conns) = start(config(), 64 * 1024);
    let mut peer = accept(&mut conns, 10_000, DEFAULT_MAX_FRAME_LENGTH).await;
    client.wait_up().await.unwrap();
    let unknown: Vec<String> = (0..100).map(|i| format!("{i:032x}")).collect();
    let mut ids = unknown;
    ids.push(local_id(&client));
    send(
        &mut peer,
        &Frame::Deliver {
            local_ids: ids,
            payload: Bytes::new(),
        },
    )
    .await;
    while client.stats.delivered.load(Ordering::Relaxed) == 0 {
        tokio::task::yield_now().await;
    }
    assert_eq!(client.stats.delivered.load(Ordering::Relaxed), 1);
    assert_eq!(client.local_count(), 1);
}

#[tokio::test(start_paused = true)]
async fn returned_messages_are_capped() {
    let (client, _conns) = start(config(), 64 * 1024);
    for _ in 0..client.cfg.local_capacity * 2 {
        client.keep_returned("q".into(), Bytes::new());
    }
    assert_eq!(
        client.returned.get("q").unwrap().len(),
        client.cfg.local_capacity
    );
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

#[tokio::test]
async fn valid_prefix_means_a_valid_channel_name() {
    let (client, _conns) = start(config(), 1024);
    let long = "p".repeat(255);
    for len in [0, 1, 188, 189, 190, 255] {
        let prefix = &long[..len];
        let name = client.channel_name(prefix);
        assert_eq!(
            client.is_valid_prefix(prefix),
            tutti_protocol::names::is_valid_wire_channel(&name),
            "{len}"
        );
    }
    for prefix in ["a.b", "a-b_c", "a!b", "a b", "é", "."] {
        let name = client.channel_name(prefix);
        assert_eq!(
            client.is_valid_prefix(prefix),
            tutti_protocol::names::is_valid_wire_channel(&name),
            "{prefix}"
        );
    }
}
