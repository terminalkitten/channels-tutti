use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncRead, AsyncWrite, ReadHalf};
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_util::codec::{FramedRead, FramedWrite, LengthDelimitedCodec};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;
use tutti_protocol::names::{
    is_valid_proc_key, is_valid_wire_channel as is_valid_channel,
    is_valid_wire_group as is_valid_group,
};
use tutti_protocol::{
    codec, decode, encode, goodbye, is_too_large, peek_opcode, DecodeError, ErrorCode, Frame,
    MIN_SUPPORTED_VERSION, NONCE_LEN, PROTOCOL_VERSION,
};

use crate::metrics;
use crate::state::{Conn, State};

pub const HELLO_TIMEOUT: Duration = Duration::from_secs(5);
const DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Clone)]
pub struct ConnOpts {
    pub server_id: String,
    pub max_frame_length: u32,
    pub heartbeat_ms: u32,
    pub outbound_capacity: usize,
}

type Source<S> = FramedRead<ReadHalf<S>, LengthDelimitedCodec>;

/// Length prefix of every frame, from [`codec`].
const LEN_FIELD: usize = 4;

fn goodbye(reason: &str) -> Bytes {
    encode(&Frame::Goodbye {
        reason: reason.to_owned(),
    })
}

/// Runs one connection, in a `conn` span that gets its `conn_id` and `proc_key` once
/// the handshake succeeds.
pub async fn run<S>(stream: S, state: Arc<State>, opts: Arc<ConnOpts>, shutdown: CancellationToken)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let span = tracing::debug_span!(
        "conn",
        conn_id = tracing::field::Empty,
        proc_key = tracing::field::Empty
    );
    serve(stream, state, opts, shutdown).instrument(span).await;
}

async fn serve<S>(stream: S, state: Arc<State>, opts: Arc<ConnOpts>, shutdown: CancellationToken)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (read, write) = tokio::io::split(stream);
    let mut source = FramedRead::new(read, codec(opts.max_frame_length));
    let mut sink = FramedWrite::new(write, codec(opts.max_frame_length));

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
    let hello = match timeout(HELLO_TIMEOUT, source.next()).await {
        Ok(Some(Ok(body))) => decode(&body.freeze()),
        Ok(Some(Err(e))) if is_too_large(&e) => {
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
    let Some((conn, kept)) = state.register(proc_key, tx) else {
        let _ = sink.send(goodbye(goodbye::PROC_KEY_IN_USE)).await;
        return;
    };
    let replay = state.encode_kept(&kept);
    drop(kept);
    let welcome = encode(&Frame::Welcome {
        server_id: opts.server_id.clone(),
        max_frame_length: opts.max_frame_length,
        heartbeat_ms: opts.heartbeat_ms,
    });
    if sink.send(welcome).await.is_err() {
        state.on_disconnect(&conn);
        state.keep_unsent(&conn.proc_key, &replay);
        return;
    }
    let span = tracing::Span::current();
    span.record("conn_id", conn.id);
    span.record("proc_key", conn.proc_key.as_str());
    tracing::debug!("connected");
    state.metrics.connections.fetch_add(1, Ordering::Relaxed);

    let counting = state.clone();
    let count = move |frame: &Bytes| {
        if let Some(op) = peek_opcode(frame) {
            metrics::inc(&counting.metrics.frames_out[usize::from(op)]);
        }
    };
    // The codec refuses these; they'd fail the write and come back forever.
    let max = opts.max_frame_length as usize;
    let fitting = state.clone();
    let fits = move |frame: &Bytes| {
        let fits = frame.len() <= max;
        if !fits {
            metrics::inc(&fitting.metrics.dropped_too_large);
        }
        fits
    };
    // Writes the kept DELIVERs first, then the queue. On a write error, hands back the
    // frames none of which reached the socket, and its queue, so undelivered DELIVERs can
    // go to the grace buffer.
    let mut writer = tokio::spawn(async move {
        let mut rx = rx;
        let mut batch = replay;
        loop {
            batch.retain(&fits);
            batch.iter().for_each(&count);
            if let Err(unwritten) = write_batch(&mut sink, &batch).await {
                batch.drain(..unwritten);
                return Some((batch, rx));
            }
            batch.clear();
            batch.shrink_to(1024);
            let Some(first) = rx.recv().await else {
                break;
            };
            batch.push(first);
            while let Ok(more) = rx.try_recv() {
                batch.push(more);
            }
        }
        let _ = SinkExt::<Bytes>::close(&mut sink).await;
        None
    });

    let proc_key = conn.proc_key.clone();
    let mut unsent = None;
    let mut writer_done = false;
    // A failed write means the peer is gone: end now, without waiting for the reader
    // to notice, so senders switch to the grace buffer.
    let reason = tokio::select! {
        reason = read_loop(&mut source, &state, &conn, &opts, &shutdown) => reason,
        out = &mut writer => {
            writer_done = true;
            unsent = out.ok().flatten();
            None
        }
    };
    if let Some(reason) = reason {
        conn.push(|| goodbye(reason));
    }
    state.on_disconnect(&conn);
    state.metrics.connections.fetch_sub(1, Ordering::Relaxed);
    tracing::debug!(?reason, "disconnected");
    drop(conn);
    if !writer_done {
        match timeout(DRAIN_TIMEOUT, &mut writer).await {
            Ok(out) => unsent = out.ok().flatten(),
            Err(_) => writer.abort(),
        }
    }
    if let Some((mut frames, mut rx)) = unsent {
        rx.close();
        while let Ok(frame) = rx.try_recv() {
            frames.push(frame);
        }
        state.keep_unsent(&proc_key, &frames);
    }
}

/// Writes and flushes `batch`. On failure, the index of the first frame of the unwritten
/// tail: frames before it were at least partly handed to the stream, so they're never
/// sent again (at most once).
async fn write_batch<W: AsyncWrite + Unpin>(
    sink: &mut FramedWrite<W, LengthDelimitedCodec>,
    batch: &[Bytes],
) -> Result<(), usize> {
    let mut fed = 0;
    for frame in batch {
        if sink.feed(frame.clone()).await.is_err() {
            break;
        }
        fed += 1;
    }
    if fed == batch.len() && SinkExt::<Bytes>::flush(sink).await.is_ok() {
        return Ok(());
    }
    let mut left = sink.write_buffer().len();
    let mut unwritten = fed;
    while let Some(frame) = unwritten.checked_sub(1).map(|i| &batch[i]) {
        if left < LEN_FIELD + frame.len() {
            break;
        }
        left -= LEN_FIELD + frame.len();
        unwritten -= 1;
    }
    tracing::debug!(
        attempted = unwritten,
        unwritten = batch.len() - unwritten,
        "write failed"
    );
    Err(unwritten)
}

async fn read_loop<S>(
    source: &mut Source<S>,
    state: &State,
    conn: &Arc<Conn>,
    opts: &ConnOpts,
    shutdown: &CancellationToken,
) -> Option<&'static str>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let idle = Duration::from_millis(u64::from(opts.heartbeat_ms) * 3);
    loop {
        let next = tokio::select! {
            () = shutdown.cancelled() => return Some(goodbye::SHUTDOWN),
            next = timeout(idle, source.next()) => next,
        };
        let body = match next {
            Err(_) => return Some(goodbye::TIMEOUT),
            Ok(None) => return None,
            Ok(Some(Err(e))) => return is_too_large(&e).then_some(goodbye::TOO_LARGE),
            Ok(Some(Ok(body))) => body.freeze(),
        };
        let reply = match decode(&body) {
            Ok(frame) => {
                metrics::inc(&state.metrics.frames_in[usize::from(frame.opcode())]);
                match dispatch(frame, state, conn) {
                    Ok(reply) => reply,
                    Err(()) => return Some(goodbye::BAD_FRAME),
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
        // Waits for outbound room, so a client that stops reading stalls its own
        // reader until it disconnects; heartbeat timeouts don't fire meanwhile.
        if let Some(reply) = reply {
            if !conn.send(encode(&reply)).await {
                return None;
            }
        }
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
        Err(code) => Frame::Err {
            req_id,
            code,
            message: format!("{code:?}"),
        },
    }
}

fn ttl(ms: u32) -> Duration {
    Duration::from_millis(ms.into())
}

fn dispatch(frame: Frame, state: &State, conn: &Arc<Conn>) -> Result<Option<Frame>, ()> {
    const BAD_CHANNEL: &str = "invalid channel name";
    const BAD_GROUP: &str = "invalid group name";
    Ok(Some(match frame {
        Frame::Send {
            req_id,
            channel,
            ttl_ms,
            payload,
        } => {
            if !is_valid_channel(&channel) {
                err(req_id, ErrorCode::InvalidName, BAD_CHANNEL)
            } else {
                ok_or_err(req_id, state.send(channel, ttl(ttl_ms), &payload))
            }
        }
        Frame::Recv { req_id, channel } => {
            if !is_valid_channel(&channel) || channel.contains('!') {
                err(
                    req_id,
                    ErrorCode::InvalidName,
                    "RECV takes a normal channel name",
                )
            } else {
                match state.recv(conn, req_id, channel) {
                    Some(payload) => Frame::RecvResult { req_id, payload },
                    None => return Ok(None),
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
            if !is_valid_group(&group) {
                err(req_id, ErrorCode::InvalidName, BAD_GROUP)
            } else if !is_valid_channel(&channel) {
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
            if !is_valid_group(&group) {
                err(req_id, ErrorCode::InvalidName, BAD_GROUP)
            } else if !is_valid_channel(&channel) {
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
            if !is_valid_group(&group) {
                err(req_id, ErrorCode::InvalidName, BAD_GROUP)
            } else {
                state.group_send(&group, ttl(ttl_ms), &payload);
                Frame::Ok { req_id }
            }
        }
        Frame::Flush { req_id } => ok_or_err(req_id, state.flush()),
        Frame::Ping { nonce } => Frame::Pong { nonce },
        _ => return Err(()),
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

    fn frames(n: usize) -> Vec<Bytes> {
        (0..n).map(|i| Bytes::from(vec![i as u8; 10])).collect()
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
            codec(1024),
        );
        assert_eq!(write_batch(&mut sink, &batch).await, Err(3));
        assert_eq!(sink.get_ref().got.len(), 30);

        // Fails while making room mid-batch: frames never encoded are unwritten too.
        let mut sink = FramedWrite::new(
            Breaks {
                room: 14,
                got: vec![],
            },
            codec(1024),
        );
        sink.set_backpressure_boundary(28);
        assert_eq!(write_batch(&mut sink, &batch).await, Err(1));

        let mut sink = FramedWrite::new(
            Breaks {
                room: 70,
                got: vec![],
            },
            codec(1024),
        );
        assert_eq!(write_batch(&mut sink, &batch).await, Ok(()));
    }
}
