#![expect(
    clippy::unwrap_used,
    reason = "panicking is how tests and benches fail"
)]

use std::path::PathBuf;
use std::time::Duration;

use bytes::Bytes;
use clap::Parser;
use futures_util::{SinkExt, StreamExt};
use tempfile::TempDir;
use tokio::net::{TcpStream, UnixStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_util::codec::Framed;
use tutti_broker::{Config, Server};
use tutti_protocol::{decode, encode, ErrorCode, Frame, FrameCodec, PROTOCOL_VERSION};

const WAIT: Duration = Duration::from_secs(2);
const MIN: u32 = 60_000;

struct Broker {
    _dir: TempDir,
    path: PathBuf,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

async fn broker(extra: &[&str]) -> Broker {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tutti.sock");
    let listen = format!("unix://{}", path.display());
    let mut args = vec!["tutti-broker", "--listen", &listen];
    args.extend_from_slice(extra);
    let server = Server::bind(&Config::try_parse_from(args).unwrap())
        .await
        .unwrap();
    let (stop, stopped) = oneshot::channel();
    let task = tokio::spawn(server.run(async {
        let _ = stopped.await;
    }));
    Broker {
        _dir: dir,
        path,
        stop,
        task,
    }
}

impl Broker {
    async fn client(&self, proc_key: &str) -> Client {
        let mut c = Client::raw(&self.path).await;
        c.hello(proc_key).await;
        assert!(matches!(c.recv().await, Frame::Welcome { .. }));
        c
    }

    async fn shutdown(self) {
        self.stop.send(()).unwrap();
        timeout(Duration::from_secs(5), self.task)
            .await
            .unwrap()
            .unwrap();
    }
}

struct Client(Framed<UnixStream, FrameCodec>);

impl Client {
    /// Connected and past CHALLENGE, before HELLO.
    async fn raw(path: &PathBuf) -> Self {
        let stream = UnixStream::connect(path).await.unwrap();
        let mut c = Self(Framed::new(stream, FrameCodec::new(16 * 1024 * 1024)));
        let Frame::Challenge { version, .. } = c.recv().await else {
            panic!("no CHALLENGE")
        };
        assert_eq!(version, PROTOCOL_VERSION);
        c
    }

    async fn hello(&mut self, proc_key: &str) {
        self.send(Frame::Hello {
            version: PROTOCOL_VERSION,
            proc_key: proc_key.into(),
            auth: Bytes::new(),
        })
        .await;
    }

    async fn send(&mut self, frame: Frame) {
        self.0.send(encode(&frame)).await.unwrap();
    }

    async fn send_raw(&mut self, body: Vec<u8>) {
        self.0.send(Bytes::from(body)).await.unwrap();
    }

    async fn recv(&mut self) -> Frame {
        let body = timeout(WAIT, self.0.next())
            .await
            .expect("timed out")
            .expect("closed")
            .unwrap();
        decode(&body.freeze()).unwrap()
    }

    /// Asserts nothing arrives for a short while.
    async fn quiet(&mut self) {
        if let Ok(Some(frame)) = timeout(Duration::from_millis(200), self.0.next()).await {
            panic!("unexpected frame: {:?}", decode(&frame.unwrap().freeze()));
        }
    }

    /// Expects GOODBYE `reason`, then the connection closing.
    async fn goodbye(&mut self, reason: &str) {
        assert_eq!(
            self.recv().await,
            Frame::Goodbye {
                reason: reason.into()
            }
        );
        let end = timeout(WAIT, self.0.next()).await.expect("not closed");
        assert!(end.is_none() || end.unwrap().is_err());
    }

    /// Sends a request and returns its reply.
    async fn call(&mut self, frame: Frame) -> Frame {
        self.send(frame).await;
        self.recv().await
    }

    async fn ok(&mut self, frame: Frame) {
        let req_id = req_id(&frame);
        assert_eq!(self.call(frame).await, Frame::Ok { req_id });
    }

    async fn err(&mut self, frame: Frame) -> ErrorCode {
        match self.call(frame).await {
            Frame::Err { code, .. } => code,
            other => panic!("expected ERR, got {other:?}"),
        }
    }
}

fn req_id(frame: &Frame) -> u32 {
    match frame {
        Frame::Send { req_id, .. }
        | Frame::Recv { req_id, .. }
        | Frame::RecvCancel { req_id }
        | Frame::GroupAdd { req_id, .. }
        | Frame::GroupDiscard { req_id, .. }
        | Frame::GroupSend { req_id, .. }
        | Frame::Flush { req_id } => *req_id,
        other => panic!("no req_id in {other:?}"),
    }
}

fn send(req_id: u32, channel: &str, payload: &'static [u8]) -> Frame {
    Frame::Send {
        req_id,
        channel: channel.into(),
        ttl_ms: MIN,
        payload: Bytes::from_static(payload),
    }
}
fn recv(req_id: u32, channel: &str) -> Frame {
    Frame::Recv {
        req_id,
        channel: channel.into(),
    }
}
fn group_add(req_id: u32, group: &str, channel: &str) -> Frame {
    Frame::GroupAdd {
        req_id,
        group: group.into(),
        channel: channel.into(),
    }
}
fn group_send(req_id: u32, group: &str, payload: &'static [u8]) -> Frame {
    Frame::GroupSend {
        req_id,
        group: group.into(),
        ttl_ms: MIN,
        payload: Bytes::from_static(payload),
    }
}
fn deliver(ids: &[&str], payload: &'static [u8]) -> Frame {
    Frame::Deliver {
        local_ids: ids.iter().map(|s| s.to_string()).collect(),
        payload: Bytes::from_static(payload),
    }
}
fn result(req_id: u32, payload: &'static [u8]) -> Frame {
    Frame::RecvResult {
        req_id,
        payload: Bytes::from_static(payload),
    }
}

#[tokio::test]
async fn handshake_and_ping() {
    let b = broker(&[]).await;
    let mut c = Client::raw(&b.path).await;
    c.hello("a!").await;
    let Frame::Welcome {
        max_frame_length,
        heartbeat_ms,
        server_id,
    } = c.recv().await
    else {
        panic!()
    };
    assert_eq!((max_frame_length, heartbeat_ms), (1024 * 1024, 5000));
    assert_eq!(server_id.len(), 16);
    assert_eq!(
        c.call(Frame::Ping { nonce: 42 }).await,
        Frame::Pong { nonce: 42 }
    );
    b.shutdown().await;
}

#[tokio::test]
async fn handshake_rejections() {
    let b = broker(&[]).await;

    let mut c = Client::raw(&b.path).await;
    c.send(Frame::Hello {
        version: 99,
        proc_key: "a!".into(),
        auth: Bytes::new(),
    })
    .await;
    c.goodbye("version").await;

    let mut c = Client::raw(&b.path).await;
    c.hello("no-bang").await;
    c.goodbye("bad_proc_key").await;

    let mut c = Client::raw(&b.path).await;
    c.hello("specific.dotted!").await;
    c.goodbye("bad_proc_key").await;

    let mut c = Client::raw(&b.path).await;
    c.send(Frame::Hello {
        version: PROTOCOL_VERSION,
        proc_key: "a!".into(),
        auth: Bytes::from_static(b"x"),
    })
    .await;
    c.goodbye("unauthorized").await;

    let mut c = Client::raw(&b.path).await;
    c.send(Frame::Ping { nonce: 1 }).await;
    c.goodbye("bad_frame").await;

    let _first = b.client("a!").await;
    let mut c = Client::raw(&b.path).await;
    c.hello("a!").await;
    c.goodbye("proc_key_in_use").await;

    b.shutdown().await;
}

#[tokio::test]
async fn proc_key_is_free_again_after_disconnect() {
    let b = broker(&[]).await;
    drop(b.client("a!").await);
    for _ in 0..50 {
        let mut c = Client::raw(&b.path).await;
        c.hello("a!").await;
        if matches!(c.recv().await, Frame::Welcome { .. }) {
            return b.shutdown().await;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("proc key never released");
}

#[tokio::test]
async fn invalid_names_are_rejected() {
    let b = broker(&[]).await;
    let mut c = b.client("a!").await;
    assert_eq!(
        c.err(send(1, "bad name", b"")).await,
        ErrorCode::InvalidName
    );
    assert_eq!(
        c.err(send(2, &"x".repeat(256), b"")).await,
        ErrorCode::InvalidName
    );
    assert_eq!(c.err(recv(3, "specific.a!x")).await, ErrorCode::InvalidName);
    assert_eq!(
        c.err(group_add(4, "g!", "chan")).await,
        ErrorCode::InvalidName
    );
    assert_eq!(
        c.err(group_add(5, "g", "bad/chan")).await,
        ErrorCode::InvalidName
    );
    assert_eq!(c.err(group_send(6, "", b"")).await, ErrorCode::InvalidName);
    c.ok(send(7, &"x".repeat(255), b"")).await;
    b.shutdown().await;
}

#[tokio::test]
async fn send_to_specific_channel_delivers_to_owner() {
    let b = broker(&[]).await;
    let mut p1 = b.client("p1!").await;
    let mut p2 = b.client("p2!").await;
    p1.ok(send(1, "specific.p2!abc", b"hi")).await;
    assert_eq!(p2.recv().await, deliver(&["abc"], b"hi"));
    p1.ok(send(2, "specific.gone!abc", b"hi")).await;
    p1.quiet().await;
    b.shutdown().await;
}

#[tokio::test]
async fn specific_channels_route_by_token_under_any_prefix() {
    let b = broker(&[]).await;
    let mut p1 = b.client("p1!").await;
    let mut p2 = b.client("p2!").await;
    p1.ok(send(1, "specific.p2!a", b"1")).await;
    p1.ok(send(2, "worker.p2!b", b"2")).await;
    p1.ok(send(3, "p2!c", b"3")).await;
    assert_eq!(p2.recv().await, deliver(&["a"], b"1"));
    assert_eq!(p2.recv().await, deliver(&["b"], b"2"));
    assert_eq!(p2.recv().await, deliver(&["c"], b"3"));
    b.shutdown().await;
}

#[tokio::test]
async fn send_to_normal_channel_serves_waiter_first() {
    let b = broker(&[]).await;
    let mut rx = b.client("rx!").await;
    let mut tx = b.client("tx!").await;
    rx.send(recv(7, "worker")).await;
    rx.quiet().await;
    tx.ok(send(1, "worker", b"job")).await;
    assert_eq!(rx.recv().await, result(7, b"job"));
    b.shutdown().await;
}

#[tokio::test]
async fn send_to_normal_channel_queues_until_capacity() {
    let b = broker(&["--default-capacity", "2"]).await;
    let mut c = b.client("a!").await;
    c.ok(send(1, "worker", b"1")).await;
    c.ok(send(2, "worker", b"2")).await;
    assert_eq!(c.err(send(3, "worker", b"3")).await, ErrorCode::ChannelFull);
    assert_eq!(c.call(recv(4, "worker")).await, result(4, b"1"));
    c.ok(send(5, "worker", b"5")).await;
    b.shutdown().await;
}

#[tokio::test]
async fn err_message_is_the_code_name() {
    let b = broker(&["--default-capacity", "1"]).await;
    let mut c = b.client("a!").await;
    c.ok(send(1, "worker", b"1")).await;
    let Frame::Err { message, .. } = c.call(send(2, "worker", b"2")).await else {
        panic!("expected ERR");
    };
    assert_eq!(message, "channel_full");
    b.shutdown().await;
}

#[tokio::test]
async fn capacity_globs_override_the_default() {
    let b = broker(&["--default-capacity", "1", "--capacity", "big.*=3"]).await;
    let mut c = b.client("a!").await;
    for i in 0..3 {
        c.ok(send(i, "big.q", b"x")).await;
    }
    assert_eq!(c.err(send(3, "big.q", b"x")).await, ErrorCode::ChannelFull);
    c.ok(send(4, "small", b"x")).await;
    assert_eq!(c.err(send(5, "small", b"x")).await, ErrorCode::ChannelFull);
    b.shutdown().await;
}

#[tokio::test]
async fn recv_skips_expired_messages() {
    let b = broker(&[]).await;
    let mut c = b.client("a!").await;
    c.ok(Frame::Send {
        req_id: 1,
        channel: "q".into(),
        ttl_ms: 50,
        payload: Bytes::from_static(b"old"),
    })
    .await;
    c.ok(send(2, "q", b"new")).await;
    // Expiry rounds up to the next whole second, as in channels_redis.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(c.call(recv(3, "q")).await, result(3, b"new"));
    b.shutdown().await;
}

#[tokio::test]
async fn duplicate_recv_req_id_is_refused() {
    let b = broker(&[]).await;
    let mut c = b.client("p!").await;
    c.send(recv(1, "a")).await;
    assert_eq!(c.err(recv(1, "b")).await, ErrorCode::BadFrame);
    let mut s = b.client("s!").await;
    s.ok(send(1, "b", b"x")).await;
    s.ok(send(2, "a", b"y")).await;
    assert_eq!(c.recv().await, result(1, b"y"));
    c.quiet().await;
    b.shutdown().await;
}

#[tokio::test]
async fn recv_cancel_removes_the_waiter() {
    let b = broker(&[]).await;
    let mut rx = b.client("rx!").await;
    let mut tx = b.client("tx!").await;
    rx.send(recv(1, "q")).await;
    rx.ok(Frame::RecvCancel { req_id: 1 }).await;
    rx.ok(Frame::RecvCancel { req_id: 999 }).await;
    tx.ok(send(2, "q", b"kept")).await;
    rx.quiet().await;
    assert_eq!(rx.call(recv(3, "q")).await, result(3, b"kept"));
    b.shutdown().await;
}

#[tokio::test]
async fn closed_connection_drops_its_waiters() {
    let b = broker(&[]).await;
    let mut gone = b.client("gone!").await;
    gone.send(recv(1, "q")).await;
    gone.quiet().await;
    drop(gone);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut c = b.client("a!").await;
    c.ok(send(2, "q", b"kept")).await;
    assert_eq!(c.call(recv(3, "q")).await, result(3, b"kept"));
    b.shutdown().await;
}

#[tokio::test]
async fn each_message_goes_to_one_receiver() {
    let b = broker(&[]).await;
    let mut r1 = b.client("r1!").await;
    let mut r2 = b.client("r2!").await;
    let mut tx = b.client("tx!").await;
    r1.send(recv(1, "q")).await;
    r2.send(recv(1, "q")).await;
    r1.quiet().await;
    tx.ok(send(1, "q", b"a")).await;
    tx.ok(send(2, "q", b"b")).await;
    assert_eq!(r1.recv().await, result(1, b"a"));
    assert_eq!(r2.recv().await, result(1, b"b"));
    b.shutdown().await;
}

#[tokio::test]
async fn group_send_delivers_once_per_process() {
    let b = broker(&[]).await;
    let mut p1 = b.client("p1!").await;
    let mut p2 = b.client("p2!").await;
    for (i, ch) in ["specific.p1!a", "specific.p1!b", "specific.p2!c", "worker"]
        .iter()
        .enumerate()
    {
        p1.ok(group_add(i as u32, "chat", ch)).await;
    }
    p1.send(group_send(10, "chat", b"m")).await;
    let Frame::Deliver {
        mut local_ids,
        payload,
    } = p1.recv().await
    else {
        panic!()
    };
    local_ids.sort();
    assert_eq!(
        (local_ids, payload),
        (vec!["a".into(), "b".into()], Bytes::from_static(b"m"))
    );
    assert_eq!(p1.recv().await, Frame::Ok { req_id: 10 });
    assert_eq!(p2.recv().await, deliver(&["c"], b"m"));
    p1.quiet().await;
    assert_eq!(p2.call(recv(11, "worker")).await, result(11, b"m"));
    b.shutdown().await;
}

#[tokio::test]
async fn group_add_refresh_and_discard() {
    let b = broker(&[]).await;
    let mut c = b.client("p!").await;
    c.ok(group_add(1, "g", "specific.p!a")).await;
    c.ok(group_add(2, "g", "specific.p!a")).await;
    c.send(group_send(3, "g", b"1")).await;
    assert_eq!(c.recv().await, deliver(&["a"], b"1"));
    assert_eq!(c.recv().await, Frame::Ok { req_id: 3 });
    c.ok(Frame::GroupDiscard {
        req_id: 4,
        group: "g".into(),
        channel: "specific.p!a".into(),
    })
    .await;
    c.ok(Frame::GroupDiscard {
        req_id: 5,
        group: "g".into(),
        channel: "specific.p!a".into(),
    })
    .await;
    c.ok(group_send(6, "g", b"2")).await;
    c.quiet().await;
    b.shutdown().await;
}

#[tokio::test]
async fn group_memberships_expire() {
    let b = broker(&["--group-expiry", "1"]).await;
    let mut c = b.client("p!").await;
    c.ok(group_add(1, "g", "specific.p!a")).await;
    // 1 s, rounded up to the next whole second as in channels_redis: at most 2 s.
    tokio::time::sleep(Duration::from_millis(2100)).await;
    c.ok(group_send(2, "g", b"late")).await;
    c.quiet().await;
    b.shutdown().await;
}

#[tokio::test]
async fn group_send_ignores_full_normal_channels() {
    let b = broker(&["--default-capacity", "1"]).await;
    let mut c = b.client("p!").await;
    c.ok(group_add(1, "g", "worker")).await;
    c.ok(group_send(2, "g", b"1")).await;
    c.ok(group_send(3, "g", b"2")).await;
    assert_eq!(c.call(recv(4, "worker")).await, result(4, b"1"));
    b.shutdown().await;
}

#[tokio::test]
async fn groups_survive_a_reconnect_with_the_same_proc_key() {
    let b = broker(&[]).await;
    let mut c = b.client("p!").await;
    c.ok(group_add(1, "g", "specific.p!a")).await;
    drop(c);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut c = b.client("p!").await;
    c.send(group_send(2, "g", b"back")).await;
    assert_eq!(c.recv().await, deliver(&["a"], b"back"));
    assert_eq!(c.recv().await, Frame::Ok { req_id: 2 });
    b.shutdown().await;
}

#[tokio::test]
async fn grace_buffer_larger_than_the_outbound_queue_is_replayed_whole() {
    let b = broker(&["--outbound-capacity", "4"]).await;
    drop(b.client("p!").await);
    let mut sender = b.client("s!").await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    for i in 0..100u32 {
        sender
            .ok(Frame::Send {
                req_id: i,
                channel: "specific.p!a".into(),
                ttl_ms: MIN,
                payload: Bytes::from(i.to_string()),
            })
            .await;
    }
    let mut c = b.client("p!").await;
    sender.ok(send(100, "specific.p!a", b"after")).await;
    for i in 0..100u32 {
        assert_eq!(
            c.recv().await,
            Frame::Deliver {
                local_ids: vec!["a".into()],
                payload: Bytes::from(i.to_string()),
            }
        );
    }
    assert_eq!(c.recv().await, deliver(&["a"], b"after"));
    b.shutdown().await;
}

#[tokio::test]
async fn flush_clears_everything_and_fails_waiters() {
    let b = broker(&[]).await;
    let mut waiter = b.client("w!").await;
    let mut c = b.client("p!").await;
    waiter.send(recv(1, "empty")).await;
    c.ok(send(1, "q", b"x")).await;
    c.ok(group_add(2, "g", "specific.p!a")).await;
    c.ok(Frame::Flush { req_id: 3 }).await;
    let Frame::Err {
        req_id: 1,
        code: ErrorCode::Internal,
        ..
    } = waiter.recv().await
    else {
        panic!()
    };
    c.ok(group_send(4, "g", b"gone")).await;
    c.send(recv(5, "q")).await;
    c.quiet().await;
    b.shutdown().await;
}

#[tokio::test]
async fn flush_can_be_disabled() {
    let b = broker(&["--disable-flush"]).await;
    let mut c = b.client("p!").await;
    assert_eq!(
        c.err(Frame::Flush { req_id: 1 }).await,
        ErrorCode::NotSupported
    );
    b.shutdown().await;
}

#[tokio::test]
async fn messages_from_one_sender_arrive_in_order() {
    let b = broker(&["--default-capacity", "1000"]).await;
    let mut tx = b.client("tx!").await;
    let mut rx = b.client("rx!").await;
    let payloads: Vec<Bytes> = (0..500u32)
        .map(|i| Bytes::from(i.to_be_bytes().to_vec()))
        .collect();
    for (i, p) in payloads.iter().enumerate() {
        tx.send(Frame::Send {
            req_id: i as u32,
            channel: "specific.rx!a".into(),
            ttl_ms: MIN,
            payload: p.clone(),
        })
        .await;
        tx.send(Frame::Send {
            req_id: i as u32,
            channel: "q".into(),
            ttl_ms: MIN,
            payload: p.clone(),
        })
        .await;
    }
    for p in &payloads {
        assert_eq!(
            rx.recv().await,
            Frame::Deliver {
                local_ids: vec!["a".into()],
                payload: p.clone()
            }
        );
    }
    for (i, p) in payloads.iter().enumerate() {
        let i = i as u32;
        assert_eq!(
            rx.call(recv(i, "q")).await,
            Frame::RecvResult {
                req_id: i,
                payload: p.clone()
            }
        );
    }
    b.shutdown().await;
}

#[tokio::test]
async fn idle_connections_are_closed_after_three_heartbeats() {
    let b = broker(&["--heartbeat-ms", "100"]).await;
    let mut c = b.client("p!").await;
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(
            c.call(Frame::Ping { nonce: 1 }).await,
            Frame::Pong { nonce: 1 }
        );
    }
    tokio::time::sleep(Duration::from_millis(250)).await;
    c.goodbye("timeout").await;
    b.shutdown().await;
}

#[tokio::test]
async fn oversized_frames_close_the_connection() {
    let b = broker(&["--max-frame-length", "1024"]).await;
    let mut c = b.client("p!").await;
    c.send_raw(vec![0; 2048]).await;
    c.goodbye("too_large").await;
    b.shutdown().await;
}

#[tokio::test]
async fn frames_before_hello_are_small() {
    let b = broker(&[]).await;
    let mut c = Client::raw(&b.path).await;
    c.send_raw(vec![0; 4200]).await;
    c.goodbye("too_large").await;
    let mut c = b.client("p!").await;
    c.ok(Frame::Send {
        req_id: 1,
        channel: "q".into(),
        ttl_ms: MIN,
        payload: Bytes::from(vec![0; 100_000]),
    })
    .await;
    b.shutdown().await;
}

#[tokio::test]
async fn connections_beyond_the_cap_are_closed() {
    let b = broker(&["--max-connections", "1"]).await;
    let c = b.client("p!").await;
    let mut extra = Framed::new(
        UnixStream::connect(&b.path).await.unwrap(),
        FrameCodec::new(1 << 20),
    );
    let end = timeout(WAIT, extra.next()).await.expect("not closed");
    assert!(end.is_none() || end.unwrap().is_err());
    drop(c);
    tokio::time::sleep(Duration::from_millis(100)).await;
    b.client("q!").await;
    b.shutdown().await;
}

#[tokio::test]
async fn unknown_opcode_with_req_id_gets_err_and_stays_connected() {
    let b = broker(&[]).await;
    let mut c = b.client("p!").await;
    c.send_raw(vec![0x92, 0x70, 0x05]).await;
    let Frame::Err {
        req_id: 5,
        code: ErrorCode::BadFrame,
        ..
    } = c.recv().await
    else {
        panic!()
    };
    assert_eq!(
        c.call(Frame::Ping { nonce: 2 }).await,
        Frame::Pong { nonce: 2 }
    );
    b.shutdown().await;
}

#[tokio::test]
async fn malformed_frames_close_the_connection() {
    let b = broker(&[]).await;
    let mut c = b.client("p!").await;
    c.send_raw(vec![0x92, 0x02, 0xc0]).await;
    c.goodbye("bad_frame").await;
    let mut c = b.client("q!").await;
    c.send(Frame::Ok { req_id: 1 }).await;
    c.goodbye("bad_frame").await;
    b.shutdown().await;
}

#[tokio::test]
async fn tcp_listener_works() {
    let config = Config::try_parse_from(["tutti-broker", "--listen", "tcp://127.0.0.1:0"]).unwrap();
    let server = Server::bind(&config).await.unwrap();
    let addr = server.tcp_addrs()[0];
    let (stop, stopped) = oneshot::channel::<()>();
    let task = tokio::spawn(server.run(async {
        let _ = stopped.await;
    }));
    let mut c = Framed::new(
        TcpStream::connect(addr).await.unwrap(),
        FrameCodec::new(1 << 20),
    );
    let body = c.next().await.unwrap().unwrap().freeze();
    assert!(matches!(decode(&body), Ok(Frame::Challenge { .. })));
    stop.send(()).unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn metrics_endpoint() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let args = [
        "tutti-broker",
        "--listen",
        "tcp://127.0.0.1:0",
        "--metrics-listen",
        "127.0.0.1:0",
    ];
    let server = Server::bind(&Config::try_parse_from(args).unwrap())
        .await
        .unwrap();
    let metrics = server.metrics_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let task = tokio::spawn(server.run(async {
        let _ = stopped.await;
    }));
    let mut http = TcpStream::connect(metrics).await.unwrap();
    http.write_all(b"GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n")
        .await
        .unwrap();
    let mut response = String::new();
    http.read_to_string(&mut response).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
    for line in [
        "# TYPE tutti_connections gauge",
        "tutti_connections 0",
        "tutti_queued_bytes 0",
        "tutti_dropped_total{reason=\"capacity\"} 0",
        "tutti_handshake_failures_total 0",
    ] {
        assert!(response.contains(line), "{line} missing from:\n{response}");
    }
    stop.send(()).unwrap();
    task.await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn unix_socket_mode_stale_socket_and_cleanup() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let listen = |name: &str| {
        let url = format!("unix://{}", dir.path().join(name).display());
        Config::try_parse_from(["tutti-broker", "--listen", &url]).unwrap()
    };
    drop(std::os::unix::net::UnixListener::bind(dir.path().join("s.sock")).unwrap());
    let server = Server::bind(&listen("s.sock")).await.unwrap();
    let path = dir.path().join("s.sock");
    let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);
    server.run(async {}).await;
    assert!(!path.exists(), "socket file removed on shutdown");
    std::fs::write(dir.path().join("file"), b"").unwrap();
    assert!(Server::bind(&listen("file")).await.is_err());
    assert!(dir.path().join("file").exists());
}

#[cfg(unix)]
#[tokio::test]
async fn unix_socket_of_a_live_broker_is_left_alone() {
    use std::os::unix::net::{UnixListener, UnixStream};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("s.sock");
    let url = format!("unix://{}", path.display());
    let config = Config::try_parse_from(["tutti-broker", "--listen", &url]).unwrap();
    let live = UnixListener::bind(&path).unwrap();
    assert!(Server::bind(&config).await.is_err());
    UnixStream::connect(&path).expect("still reachable");
    drop(live);

    // Replaced while running: shutdown leaves the newcomer's socket.
    let server = Server::bind(&config).await.unwrap();
    std::fs::remove_file(&path).unwrap();
    let _newcomer = UnixListener::bind(&path).unwrap();
    server.run(async {}).await;
    UnixStream::connect(&path).expect("newcomer's socket kept");
}

#[tokio::test]
async fn shutdown_says_goodbye() {
    let b = broker(&[]).await;
    let mut c = b.client("p!").await;
    let Broker {
        _dir, stop, task, ..
    } = b;
    stop.send(()).unwrap();
    c.goodbye("shutdown").await;
    timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn group_send_too_large_for_one_frame_is_split() {
    let b = broker(&["--max-frame-length", "1024"]).await;
    let mut c = b.client("p!").await;
    let mut sender = b.client("s!").await;
    let ids: Vec<String> = (0..100).map(|i| format!("{i:0>30}")).collect();
    for (i, id) in ids.iter().enumerate() {
        c.ok(group_add(i as u32, "g", &format!("x.p!{id}"))).await;
    }
    sender.ok(group_send(1, "g", b"live")).await;
    assert_eq!(delivered_ids(&mut c, 100).await, ids);

    // Kept for a process that's away, then replayed.
    drop(c);
    tokio::time::sleep(Duration::from_millis(100)).await;
    sender.ok(group_send(2, "g", b"kept")).await;
    let mut c = b.client("p!").await;
    assert_eq!(delivered_ids(&mut c, 100).await, ids);
    assert_eq!(
        c.call(Frame::Ping { nonce: 1 }).await,
        Frame::Pong { nonce: 1 }
    );
    b.shutdown().await;
}

async fn delivered_ids(c: &mut Client, n: usize) -> Vec<String> {
    let mut got = vec![];
    while got.len() < n {
        let Frame::Deliver { local_ids, .. } = c.recv().await else {
            panic!()
        };
        got.extend(local_ids);
    }
    got.sort();
    got
}
