use std::pin::pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio::time::{timeout, Instant};
use tokio_util::codec::{FramedRead, FramedWrite};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;
use tutti_protocol::names::{is_valid_proc_key, is_valid_wire_channel, is_valid_wire_group};
use tutti_protocol::{
    decode, encode, goodbye, peek_opcode, CodecError, DecodeError, ErrorCode, Frame, FrameCodec,
    LENGTH_PREFIX, MIN_SUPPORTED_VERSION, NONCE_LEN, PROTOCOL_VERSION,
};

use crate::metrics;
use crate::state::{Conn, Out, State};
use crate::tls::PeerId;

pub const HELLO_TIMEOUT: Duration = Duration::from_secs(5);
/// Largest frame read before HELLO is accepted: HELLO is well under it.
const HELLO_MAX_FRAME_LENGTH: u32 = 4096;
/// How long a closing connection may take to write out its queue.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(2);
/// How long a closing connection may take to write GOODBYE.
const GOODBYE_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Debug, Clone)]
pub struct ConnOpts {
    pub max_frame_length: u32,
    pub heartbeat_ms: u32,
    pub outbound_capacity: usize,
    /// The WELCOME frame, the same for every connection.
    welcome: Bytes,
}

impl ConnOpts {
    pub fn new(
        server_id: String,
        max_frame_length: u32,
        heartbeat_ms: u32,
        outbound_capacity: usize,
    ) -> Self {
        let welcome = encode(&Frame::Welcome {
            server_id,
            max_frame_length,
            heartbeat_ms,
        });
        Self {
            max_frame_length,
            heartbeat_ms,
            outbound_capacity,
            welcome,
        }
    }
}

/// A stream split into halves for the reader and the writer task.
pub trait Split: Send + 'static {
    type Read: AsyncRead + Unpin + Send + 'static;
    type Write: AsyncWrite + Unpin + Send + 'static;

    fn split(self) -> (Self::Read, Self::Write);
}

impl Split for tokio::net::TcpStream {
    type Read = tokio::net::tcp::OwnedReadHalf;
    type Write = tokio::net::tcp::OwnedWriteHalf;

    fn split(self) -> (Self::Read, Self::Write) {
        self.into_split()
    }
}

#[cfg(unix)]
impl Split for tokio::net::UnixStream {
    type Read = tokio::net::unix::OwnedReadHalf;
    type Write = tokio::net::unix::OwnedWriteHalf;

    fn split(self) -> (Self::Read, Self::Write) {
        self.into_split()
    }
}

/// Streams without owned halves, such as TLS: split behind a lock.
macro_rules! split_with_lock {
    ($($stream:ty),*) => {$(
        impl Split for $stream {
            type Read = tokio::io::ReadHalf<$stream>;
            type Write = tokio::io::WriteHalf<$stream>;

            fn split(self) -> (Self::Read, Self::Write) {
                tokio::io::split(self)
            }
        }
    )*};
}

split_with_lock!(tokio_rustls::server::TlsStream<tokio::net::TcpStream>);
#[cfg(test)]
split_with_lock!(tokio::io::DuplexStream);

type Source<R> = FramedRead<R, FrameCodec>;

fn goodbye(reason: &str) -> Bytes {
    encode(&Frame::Goodbye {
        reason: reason.to_owned(),
    })
}

/// Runs one connection, in a `conn` span that gets its `conn_id` and `proc_key` once
/// the handshake succeeds. `peer` is the client certificate's identity, with mTLS.
pub async fn run<S: Split>(
    stream: S,
    peer: Option<PeerId>,
    state: Arc<State>,
    opts: Arc<ConnOpts>,
    shutdown: &CancellationToken,
) {
    let span = tracing::debug_span!(
        "conn",
        conn_id = tracing::field::Empty,
        proc_key = tracing::field::Empty
    );
    // Its own token, so waiting on it doesn't contend with every other connection.
    serve(stream, peer, state, opts, shutdown.child_token())
        .instrument(span)
        .await;
}

async fn serve<S: Split>(
    stream: S,
    peer: Option<PeerId>,
    state: Arc<State>,
    opts: Arc<ConnOpts>,
    shutdown: CancellationToken,
) {
    let (read, write) = stream.split();
    let mut source = FramedRead::new(
        read,
        FrameCodec::new(opts.max_frame_length.min(HELLO_MAX_FRAME_LENGTH) as usize),
    );
    let mut sink = FramedWrite::new(write, FrameCodec::new(opts.max_frame_length as usize));

    let mut nonce = [0u8; NONCE_LEN];
    if getrandom::fill(&mut nonce).is_err() {
        tracing::error!("no system randomness, refusing connection");
        return;
    }
    let challenge = encode(&Frame::Challenge {
        version: PROTOCOL_VERSION,
        nonce,
    });
    if sink.send(challenge).await.is_err() {
        return;
    }
    let next = tokio::select! {
        () = shutdown.cancelled() => {
            let _ = timeout(GOODBYE_TIMEOUT, sink.send(goodbye(goodbye::SHUTDOWN))).await;
            return;
        }
        next = timeout(HELLO_TIMEOUT, source.next()) => next,
    };
    let hello = match next {
        Ok(Some(Ok(body))) => decode(&body.freeze()),
        Ok(Some(Err(CodecError::TooLarge))) => {
            metrics::inc(&state.metrics.handshake_failures);
            let _ = sink.send(goodbye(goodbye::TOO_LARGE)).await;
            return;
        }
        Err(_) => {
            metrics::inc(&state.metrics.handshake_failures);
            let _ = sink.send(goodbye(goodbye::TIMEOUT)).await;
            return;
        }
        Ok(_) => return,
    };
    let (proc_key, rejection) = match hello {
        Ok(Frame::Hello {
            version,
            proc_key,
            auth,
        }) => {
            let rejection = if !(MIN_SUPPORTED_VERSION..=PROTOCOL_VERSION).contains(&version) {
                Some(goodbye::VERSION)
            } else if !is_valid_proc_key(&proc_key) {
                Some(goodbye::BAD_PROC_KEY)
            } else if !auth.is_empty() {
                Some(goodbye::UNAUTHORIZED)
            } else {
                None
            };
            (proc_key, rejection)
        }
        _ => (String::new(), Some(goodbye::BAD_FRAME)),
    };
    if let Some(reason) = rejection {
        metrics::inc(&state.metrics.handshake_failures);
        tracing::debug!(reason, "handshake rejected");
        let _ = sink.send(goodbye(reason)).await;
        return;
    }
    let (tx, rx) = mpsc::channel(opts.outbound_capacity);
    let Some((conn, kept)) = state.register(proc_key, peer, tx) else {
        let _ = sink.send(goodbye(goodbye::PROC_KEY_IN_USE)).await;
        return;
    };
    source
        .decoder_mut()
        .set_max_frame_length(opts.max_frame_length as usize);
    let replay = state.encode_kept(&kept);
    drop(kept);
    if sink.send(opts.welcome.clone()).await.is_err() {
        state.on_disconnect(&conn);
        state.keep_unsent(&conn.proc_key, &replay);
        return;
    }
    let span = tracing::Span::current();
    span.record("conn_id", conn.id);
    span.record("proc_key", conn.proc_key.as_str());
    tracing::debug!("connected");
    state.metrics.connections.fetch_add(1, Ordering::Relaxed);

    let proc_key = conn.proc_key.clone();
    let stop = CancellationToken::new();
    let idle = idle_timeout(&opts);
    let mut writer = tokio::spawn(write_loop(
        sink,
        rx,
        replay,
        state.clone(),
        opts.max_frame_length as usize,
        idle,
        stop.clone(),
    ));
    // A failed write means the peer is gone: end now, without waiting for the reader
    // to notice, so senders switch to the grace buffer.
    let (reason, done) = tokio::select! {
        reason = read_loop(&mut source, &state, &conn, &opts, shutdown) => (reason, None),
        out = &mut writer => (None, Some(out)),
    };
    state.on_disconnect(&conn);
    state.metrics.connections.fetch_sub(1, Ordering::Relaxed);
    tracing::debug!(?reason, "disconnected");
    drop(conn);
    let out = match done {
        Some(out) => out,
        None => match timeout(DRAIN_TIMEOUT, &mut writer).await {
            Ok(out) => out,
            Err(_) => {
                stop.cancel();
                writer.await
            }
        },
    };
    let Ok(Written {
        sink,
        mut unsent,
        mut rx,
    }) = out
    else {
        return;
    };
    rx.close();
    while let Ok(frame) = rx.try_recv() {
        unsent.push(frame);
    }
    state.keep_unsent(&proc_key, &unsent);
    if let Some(mut sink) = sink {
        let _ = timeout(GOODBYE_TIMEOUT, async {
            if let Some(reason) = reason {
                sink.send(goodbye(reason)).await?;
            }
            SinkExt::<Bytes>::close(&mut sink).await
        })
        .await;
    }
}

fn idle_timeout(opts: &ConnOpts) -> Duration {
    Duration::from_millis(u64::from(opts.heartbeat_ms) * 3)
}

/// What the writer leaves: the sink if it's still whole, the frames it never wrote,
/// and its queue.
struct Written<W> {
    sink: Option<FramedWrite<W, FrameCodec>>,
    unsent: Vec<Out>,
    rx: mpsc::Receiver<Out>,
}

/// Writes the kept DELIVERs first, then the queue, until the queue closes, a write
/// fails or takes longer than `write_timeout`, or `stop`.
async fn write_loop<W: AsyncWrite + Unpin>(
    mut sink: FramedWrite<W, FrameCodec>,
    mut rx: mpsc::Receiver<Out>,
    mut batch: Vec<Out>,
    state: Arc<State>,
    max_frame_length: usize,
    write_timeout: Duration,
    stop: CancellationToken,
) -> Written<W> {
    loop {
        // The codec refuses these; they'd fail the write and come back forever.
        batch.retain(|out| {
            let fits = out.frame.len() <= max_frame_length;
            if !fits {
                metrics::inc(&state.metrics.dropped_too_large);
            }
            fits
        });
        let mut fed = 0;
        let written = tokio::select! {
            ok = timeout(write_timeout, write_batch(&mut sink, &batch, &mut fed)) => ok == Ok(true),
            () = stop.cancelled() => false,
        };
        let sent = if written {
            batch.len()
        } else {
            first_unwritten(&sink, &batch, fed)
        };
        count_frames(&state.metrics.frames_out, &batch[..sent]);
        if !written {
            batch.drain(..sent);
            return Written {
                sink: None,
                unsent: batch,
                rx,
            };
        }
        batch.clear();
        batch.shrink_to(1024);
        let first = tokio::select! {
            first = rx.recv() => first,
            () = stop.cancelled() => None,
        };
        let Some(first) = first else {
            return Written {
                sink: Some(sink),
                unsent: batch,
                rx,
            };
        };
        batch.push(first);
        while let Ok(more) = rx.try_recv() {
            batch.push(more);
        }
    }
}

/// Counts frames by opcode, one atomic add per run of the same opcode.
fn count_frames(counters: &[AtomicU64; 256], frames: &[Out]) {
    let mut ops = frames
        .iter()
        .filter_map(|out| peek_opcode(&out.frame))
        .peekable();
    while let Some(op) = ops.next() {
        let mut n = 1;
        while ops.next_if_eq(&op).is_some() {
            n += 1;
        }
        counters[usize::from(op)].fetch_add(n, Ordering::Relaxed);
    }
}

/// Writes and flushes `batch`, counting in `fed` the frames handed to the sink.
async fn write_batch<W: AsyncWrite + Unpin>(
    sink: &mut FramedWrite<W, FrameCodec>,
    batch: &[Out],
    fed: &mut usize,
) -> bool {
    for out in batch {
        if sink.feed(out.frame.clone()).await.is_err() {
            return false;
        }
        *fed += 1;
    }
    SinkExt::<Bytes>::flush(sink).await.is_ok()
}

/// After a failed or cut-off write, the index of the first frame of the unwritten
/// tail: frames before it were at least partly handed to the stream, so they're never
/// sent again (at most once).
fn first_unwritten<W>(sink: &FramedWrite<W, FrameCodec>, batch: &[Out], fed: usize) -> usize {
    let mut left = sink.write_buffer().len();
    let mut first = fed;
    while let Some(out) = first.checked_sub(1).map(|i| &batch[i]) {
        let len = LENGTH_PREFIX + out.frame.len();
        if left < len {
            break;
        }
        left -= len;
        first -= 1;
    }
    tracing::debug!(
        attempted = first,
        unwritten = batch.len() - first,
        "write failed"
    );
    first
}

async fn read_loop<R: AsyncRead + Unpin>(
    source: &mut Source<R>,
    state: &State,
    conn: &Arc<Conn>,
    opts: &ConnOpts,
    shutdown: CancellationToken,
) -> Option<&'static str> {
    let idle = idle_timeout(opts);
    let mut shutdown = pin!(shutdown.cancelled_owned());
    let mut closed = pin!(conn.closed());
    // One timer, pushed back only when it fires: no timer per frame.
    let mut idle_timer = pin!(tokio::time::sleep(idle));
    let mut waiting_since = Instant::now();
    loop {
        let next = tokio::select! {
            () = &mut shutdown => return Some(goodbye::SHUTDOWN),
            () = &mut closed => return None,
            () = &mut idle_timer => {
                if waiting_since + idle <= Instant::now() {
                    return Some(goodbye::TIMEOUT);
                }
                idle_timer.as_mut().reset(waiting_since + idle);
                continue;
            }
            next = source.next() => next,
        };
        let body = match next {
            None => return None,
            Some(Err(e)) => return matches!(e, CodecError::TooLarge).then_some(goodbye::TOO_LARGE),
            Some(Ok(body)) => body.freeze(),
        };
        let reply = match decode(&body) {
            Ok(frame) => {
                metrics::inc(&state.metrics.frames_in[usize::from(frame.opcode())]);
                match dispatch(frame, state, conn) {
                    Ok(reply) => reply,
                    Err(reason) => return Some(reason),
                }
            }
            Err(DecodeError::UnknownOpcode {
                opcode,
                req_id: Some(req_id),
            }) => Some(Frame::Err {
                req_id,
                code: ErrorCode::BadFrame,
                message: format!("unknown opcode {opcode:#04x}"),
            }),
            Err(e) => {
                tracing::debug!(error = %e, "bad frame");
                return Some(goodbye::BAD_FRAME);
            }
        };
        // Waits for outbound room, so a client that stops reading stalls its own reader.
        if let Some(reply) = reply {
            let frame = match conn.try_send(encode(&reply)) {
                Ok(()) => None,
                Err(TrySendError::Full(out)) => Some(out.frame),
                Err(TrySendError::Closed(_)) => return None,
            };
            if let Some(frame) = frame {
                let sent = tokio::select! {
                    () = &mut shutdown => return Some(goodbye::SHUTDOWN),
                    () = &mut closed => return None,
                    sent = timeout(idle, conn.send(frame)) => sent,
                };
                match sent {
                    Ok(true) => {}
                    Ok(false) => return None,
                    Err(_) => return Some(goodbye::TIMEOUT),
                }
            }
        }
        waiting_since = Instant::now();
    }
}

fn err(req_id: u32, code: ErrorCode, message: &str) -> Frame {
    Frame::Err {
        req_id,
        code,
        message: message.to_owned(),
    }
}

fn ok_or_err(req_id: u32, result: Result<(), ErrorCode>) -> Frame {
    match result {
        Ok(()) => Frame::Ok { req_id },
        Err(code) => err(req_id, code, code.as_str()),
    }
}

fn ttl(ms: u32) -> Duration {
    Duration::from_millis(ms.into())
}

/// The reply to a frame, if any, or the GOODBYE reason for a frame a client never sends.
fn dispatch(frame: Frame, state: &State, conn: &Arc<Conn>) -> Result<Option<Frame>, &'static str> {
    const BAD_CHANNEL: &str = "invalid channel name";
    const BAD_GROUP: &str = "invalid group name";
    Ok(Some(match frame {
        Frame::Send {
            req_id,
            channel,
            ttl_ms,
            payload,
        } => {
            if !is_valid_wire_channel(&channel) {
                err(req_id, ErrorCode::InvalidName, BAD_CHANNEL)
            } else {
                ok_or_err(req_id, state.send(channel, ttl(ttl_ms), &payload))
            }
        }
        Frame::Recv { req_id, channel } => {
            if !is_valid_wire_channel(&channel) || channel.contains('!') {
                err(
                    req_id,
                    ErrorCode::InvalidName,
                    "RECV takes a normal channel name",
                )
            } else {
                match state.recv(conn, req_id, channel) {
                    Ok(Some(payload)) => Frame::RecvResult { req_id, payload },
                    Ok(None) => return Ok(None),
                    Err(ErrorCode::BadFrame) => {
                        err(req_id, ErrorCode::BadFrame, "req_id is already waiting")
                    }
                    Err(code) => ok_or_err(req_id, Err(code)),
                }
            }
        }
        Frame::RecvCancel { req_id } => {
            state.recv_cancel(conn, req_id);
            Frame::Ok { req_id }
        }
        Frame::GroupAdd {
            req_id,
            group,
            channel,
        } => {
            if !is_valid_wire_group(&group) {
                err(req_id, ErrorCode::InvalidName, BAD_GROUP)
            } else if !is_valid_wire_channel(&channel) {
                err(req_id, ErrorCode::InvalidName, BAD_CHANNEL)
            } else {
                ok_or_err(req_id, state.group_add(conn, &group, &channel))
            }
        }
        Frame::GroupDiscard {
            req_id,
            group,
            channel,
        } => {
            if !is_valid_wire_group(&group) {
                err(req_id, ErrorCode::InvalidName, BAD_GROUP)
            } else if !is_valid_wire_channel(&channel) {
                err(req_id, ErrorCode::InvalidName, BAD_CHANNEL)
            } else {
                state.group_discard(conn, &group, &channel);
                Frame::Ok { req_id }
            }
        }
        Frame::GroupSend {
            req_id,
            group,
            ttl_ms,
            payload,
        } => {
            if !is_valid_wire_group(&group) {
                err(req_id, ErrorCode::InvalidName, BAD_GROUP)
            } else {
                state.group_send(&group, ttl(ttl_ms), &payload);
                Frame::Ok { req_id }
            }
        }
        Frame::Flush { req_id } => ok_or_err(req_id, state.flush()),
        Frame::Ping { nonce } => Frame::Pong { nonce },
        _ => return Err(goodbye::BAD_FRAME),
    }))
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use super::*;

    /// Accepts `room` bytes, then fails.
    struct Breaks {
        room: usize,
        got: Vec<u8>,
    }

    impl AsyncWrite for Breaks {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            if self.room == 0 {
                return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
            }
            let n = buf.len().min(self.room);
            self.room -= n;
            self.got.extend_from_slice(&buf[..n]);
            Poll::Ready(Ok(n))
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    type Peer = tokio_util::codec::Framed<tokio::io::DuplexStream, FrameCodec>;

    fn opts(heartbeat_ms: u32, outbound_capacity: usize) -> Arc<ConnOpts> {
        Arc::new(ConnOpts::new(
            "test".into(),
            1 << 20,
            heartbeat_ms,
            outbound_capacity,
        ))
    }

    /// A connection over an in-memory pipe of `buffer` bytes, past the handshake.
    async fn connect(
        state: &Arc<State>,
        opts: Arc<ConnOpts>,
        shutdown: &CancellationToken,
        buffer: usize,
    ) -> (Peer, tokio::task::JoinHandle<()>) {
        let (ours, theirs) = tokio::io::duplex(buffer);
        let (state, shutdown) = (state.clone(), shutdown.clone());
        let task = tokio::spawn(async move { run(theirs, None, state, opts, &shutdown).await });
        let mut peer = Peer::new(ours, FrameCodec::new(1 << 20));
        async fn next(p: &mut Peer) -> Frame {
            decode(&p.next().await.unwrap().unwrap().freeze()).unwrap()
        }
        assert!(matches!(next(&mut peer).await, Frame::Challenge { .. }));
        peer.send(encode(&Frame::Hello {
            version: PROTOCOL_VERSION,
            proc_key: "p!".into(),
            auth: Bytes::new(),
        }))
        .await
        .unwrap();
        assert!(matches!(next(&mut peer).await, Frame::Welcome { .. }));
        (peer, task)
    }

    /// Sends PINGs and never reads the PONGs.
    fn flood(peer: Peer) -> futures_util::stream::SplitStream<Peer> {
        let (mut sink, stream) = peer.split::<Bytes>();
        tokio::spawn(async move {
            let ping = encode(&Frame::Ping { nonce: 1 });
            while sink.send(ping.clone()).await.is_ok() {}
        });
        stream
    }

    #[tokio::test(start_paused = true)]
    async fn reader_stuck_on_a_full_queue_sees_shutdown_and_says_goodbye() {
        let state = Arc::new(State::new(Default::default()));
        let shutdown = CancellationToken::new();
        let (peer, task) = connect(&state, opts(5000, 1), &shutdown, 64).await;
        let mut pongs = flood(peer);
        tokio::time::sleep(Duration::from_millis(100)).await;
        shutdown.cancel();
        let mut last = None;
        while let Some(Ok(body)) = pongs.next().await {
            last = Some(decode(&body.freeze()).unwrap());
        }
        assert_eq!(
            last,
            Some(Frame::Goodbye {
                reason: goodbye::SHUTDOWN.into()
            })
        );
        timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn waiter_that_missed_its_result_is_disconnected() {
        let state = Arc::new(State::new(Default::default()));
        let shutdown = CancellationToken::new();
        let (mut peer, task) = connect(&state, opts(5000, 1), &shutdown, 64).await;
        peer.send(encode(&Frame::Recv {
            req_id: 1,
            channel: "q".into(),
        }))
        .await
        .unwrap();
        let _pongs = flood(peer);
        tokio::time::sleep(Duration::from_millis(100)).await;
        state
            .send(
                "q".into(),
                Duration::from_secs(60),
                &Bytes::from_static(b"x"),
            )
            .unwrap();
        timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn peer_that_stops_reading_is_dropped() {
        let state = Arc::new(State::new(Default::default()));
        let shutdown = CancellationToken::new();
        let (peer, task) = connect(&state, opts(100, 1), &shutdown, 64).await;
        let _pongs = flood(peer);
        timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn delivers_stuck_behind_a_stalled_write_go_to_grace() {
        let state = Arc::new(State::new(Default::default()));
        let shutdown = CancellationToken::new();
        let (_peer, task) = connect(&state, opts(100, 1000), &shutdown, 64).await;
        for i in 0..100u32 {
            state
                .send(
                    "x.p!a".into(),
                    Duration::from_secs(60),
                    &Bytes::from(i.to_string()),
                )
                .unwrap();
        }
        timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap();
        let (tx, _rx) = mpsc::channel(1);
        let (_conn, kept) = state.register("p!".into(), None, tx).unwrap();
        assert!(kept.len() > 90, "{}", kept.len());
        assert_eq!(kept.last().unwrap().payload, "99");
    }

    fn frames(n: usize) -> Vec<Out> {
        (0..n)
            .map(|i| Bytes::from(vec![i as u8; 10]).into())
            .collect()
    }

    async fn write(sink: &mut FramedWrite<Breaks, FrameCodec>, batch: &[Out]) -> Result<(), usize> {
        let mut fed = 0;
        if write_batch(sink, batch, &mut fed).await {
            return Ok(());
        }
        Err(first_unwritten(sink, batch, fed))
    }

    #[tokio::test]
    async fn failed_write_hands_back_only_frames_never_written() {
        let batch = frames(5);
        // Frames 0 and 1 whole, 2 bytes of frame 2.
        let mut sink = FramedWrite::new(
            Breaks {
                room: 30,
                got: vec![],
            },
            FrameCodec::new(1024),
        );
        assert_eq!(write(&mut sink, &batch).await, Err(3));
        assert_eq!(sink.get_ref().got.len(), 30);

        // Fails while making room mid-batch: frames never encoded are unwritten too.
        let mut sink = FramedWrite::new(
            Breaks {
                room: 14,
                got: vec![],
            },
            FrameCodec::new(1024),
        );
        sink.set_backpressure_boundary(28);
        assert_eq!(write(&mut sink, &batch).await, Err(1));

        let mut sink = FramedWrite::new(
            Breaks {
                room: 70,
                got: vec![],
            },
            FrameCodec::new(1024),
        );
        assert_eq!(write(&mut sink, &batch).await, Ok(()));
    }
}
