//! One client connection: handshake, then a reader (this task) and a writer task.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::stream::SplitStream;
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_util::codec::{Framed, LengthDelimitedCodec};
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
/// How long a closing connection gets to flush its last frames (e.g. GOODBYE).
const DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Clone)]
pub struct ConnOpts {
    pub server_id: String,
    pub max_frame_length: u32,
    pub heartbeat_ms: u32,
    pub outbound_capacity: usize,
}

type Source<S> = SplitStream<Framed<S, LengthDelimitedCodec>>;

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
    let (mut sink, mut source) = Framed::new(stream, codec(opts.max_frame_length)).split();

    // Handshake. A failed write only means the client is gone: nothing to clean up yet.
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
                // ponytail: no secret support until Phase 3; a client sending auth expects one.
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
    let Some(conn) = state.register(proc_key, tx) else {
        let _ = sink.send(goodbye(goodbye::PROC_KEY_IN_USE)).await;
        return;
    };
    let welcome = encode(&Frame::Welcome {
        server_id: opts.server_id.clone(),
        max_frame_length: opts.max_frame_length,
        heartbeat_ms: opts.heartbeat_ms,
    });
    if sink.send(welcome).await.is_err() {
        state.on_disconnect(&conn);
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
    // On a write error, hands back what it didn't write and its queue, so undelivered
    // DELIVERs can go to the grace buffer.
    let mut writer = tokio::spawn(async move {
        let mut rx = rx;
        let mut batch = Vec::new();
        while let Some(first) = rx.recv().await {
            batch.push(first);
            while let Ok(more) = rx.try_recv() {
                batch.push(more);
            }
            for frame in &batch {
                count(frame);
                if sink.feed(frame.clone()).await.is_err() {
                    return Some((batch, rx));
                }
            }
            if sink.flush().await.is_err() {
                return Some((batch, rx));
            }
            batch.clear();
        }
        let _ = sink.close().await;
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
    // The writer ends once every sender is gone: this one, and any held by in-flight sends.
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
        state.keep_unsent(&proc_key, frames);
    }
}

/// Reads and dispatches frames. Returns the GOODBYE reason, if the broker ends the connection.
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
        // ponytail: waits for outbound room, so a client that stops reading stalls its own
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

/// Handles one request. `Err(())` means a frame a client must never send.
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
                ok_or_err(req_id, state.send(&channel, ttl(ttl_ms), payload))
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
                match state.recv(conn, req_id, &channel) {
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
                state.group_send(&group, ttl(ttl_ms), payload);
                Frame::Ok { req_id }
            }
        }
        Frame::Flush { req_id } => ok_or_err(req_id, state.flush()),
        Frame::Ping { nonce } => Frame::Pong { nonce },
        // A second HELLO, or a broker → client frame.
        _ => return Err(()),
    }))
}
