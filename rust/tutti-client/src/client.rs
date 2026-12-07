//! The Rust side of a Tutti client: one connection per process, request bookkeeping,
//! and the local queues of this process's specific channels. No Python here.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use bytes::Bytes;
use dashmap::DashMap;
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{mpsc, oneshot, watch, Notify};
use tokio::time::timeout;
use tokio_util::codec::Framed;
use tokio_util::sync::CancellationToken;
use tutti_protocol::names::split_specific;
use tutti_protocol::{
    codec, decode, encode, ErrorCode, Frame, DEFAULT_MAX_FRAME_LENGTH, PROTOCOL_VERSION,
};

const OUTBOUND_CAPACITY: usize = 10_000;
const SWEEP_EVERY: Duration = Duration::from_secs(1);

#[derive(Debug, Clone)]
pub struct Config {
    pub host: String,
    /// Message expiry: the TTL of local messages, and the idle time before an empty
    /// local queue is dropped (twice this).
    pub expiry: Duration,
    /// Capacity of each local (specific) channel; the oldest message is dropped when full.
    pub local_capacity: usize,
    pub connect_timeout: Duration,
    /// Overrides the heartbeat interval announced by the broker.
    pub heartbeat_ms: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// The broker refused the request.
    Broker(ErrorCode, String),
    /// Not connected, or the connection was lost before the reply came.
    Connection(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Broker(code, msg) => write!(f, "{code:?}: {msg}"),
            Self::Connection(msg) => write!(f, "{msg}"),
        }
    }
}

type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
enum Reply {
    Ok,
    Err(ErrorCode, String),
    Payload(Bytes),
}

struct Pending {
    tx: oneshot::Sender<Reply>,
    /// Set for RECV: where a result goes if its caller has gone away meanwhile.
    recv_channel: Option<String>,
}

#[derive(Default)]
struct LocalQueue {
    items: VecDeque<(Instant, Bytes)>,
    notify: Arc<Notify>,
    touched: Option<Instant>,
}

#[derive(Debug, Clone)]
enum State {
    Connecting,
    Up,
    Down(String),
}

#[derive(Debug, Default)]
pub struct Stats {
    pub local_dropped: AtomicU64,
    pub delivered: AtomicU64,
}

pub struct Client {
    cfg: Config,
    /// Our process token; our process key is `{token}!`.
    token: String,
    out: mpsc::Sender<Bytes>,
    state: watch::Receiver<State>,
    next_req: AtomicU32,
    pending: DashMap<u32, Pending>,
    /// RECVs whose caller went away: req_id → channel, until the broker confirms RECV_CANCEL.
    cancelled: DashMap<u32, String>,
    /// RECV results that arrived for a caller that had gone away, served to the next receive.
    returned: DashMap<String, VecDeque<Bytes>>,
    local: DashMap<String, LocalQueue>,
    pub stats: Stats,
    /// Stops the connection task.
    shutdown: CancellationToken,
}

fn random_hex(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    getrandom::fill(&mut buf).expect("system randomness unavailable");
    buf.iter().map(|b| format!("{b:02x}")).collect()
}

impl Client {
    /// Creates the client and starts connecting in the background. Must run inside the
    /// tokio runtime.
    pub fn start(cfg: Config) -> Arc<Self> {
        let (out, out_rx) = mpsc::channel(OUTBOUND_CAPACITY);
        let (state_tx, state) = watch::channel(State::Connecting);
        let client = Arc::new(Self {
            cfg,
            // Same shape as channels_redis' client_prefix: uuid4().hex.
            token: random_hex(16),
            out,
            state,
            next_req: AtomicU32::new(1),
            pending: DashMap::new(),
            cancelled: DashMap::new(),
            returned: DashMap::new(),
            local: DashMap::new(),
            stats: Stats::default(),
            shutdown: CancellationToken::new(),
        });
        tokio::spawn(connection(Arc::downgrade(&client), out_rx, state_tx));
        tokio::spawn(sweeper(Arc::downgrade(&client)));
        client
    }

    /// `f"{prefix}.{token}!{uuid hex}"`, as channels_redis names specific channels.
    pub fn new_channel(&self, prefix: &str) -> String {
        format!("{prefix}.{}!{}", self.token, random_hex(16))
    }

    pub fn proc_key(&self) -> String {
        format!("{}!", self.token)
    }

    /// Our local id for a specific channel, if it belongs to this process.
    fn local_id<'a>(&self, channel: &'a str) -> Option<&'a str> {
        split_specific(channel)
            .filter(|(key, _)| key.strip_suffix('!') == Some(self.token.as_str()))
            .map(|(_, local)| local)
    }

    pub fn close(&self) {
        self.shutdown.cancel();
    }

    async fn wait_up(&self) -> Result<()> {
        let mut state = self.state.clone();
        let wait = async move {
            state
                .wait_for(|s| !matches!(s, State::Connecting))
                .await
                .map(|s| s.clone())
        };
        match timeout(self.cfg.connect_timeout, wait).await {
            Err(_) => Err(Error::Connection(format!(
                "can't reach the broker at {}",
                self.cfg.host
            ))),
            Ok(Err(_)) => Err(Error::Connection("client closed".into())),
            Ok(Ok(State::Down(why))) => Err(Error::Connection(why)),
            Ok(Ok(_)) => Ok(()),
        }
    }

    fn alloc_req_id(&self) -> u32 {
        loop {
            let id = self.next_req.fetch_add(1, Ordering::Relaxed);
            if id != 0 && !self.pending.contains_key(&id) && !self.cancelled.contains_key(&id) {
                return id;
            }
        }
    }

    /// Sends a request and waits for its reply. Cancellation-safe: if the caller drops
    /// the future, the pending entry is removed, and a RECV is cancelled at the broker.
    async fn request(
        &self,
        recv_channel: Option<String>,
        frame: impl FnOnce(u32) -> Frame,
    ) -> Result<Reply> {
        self.wait_up().await?;
        let req_id = self.alloc_req_id();
        let (tx, rx) = oneshot::channel();
        self.pending.insert(req_id, Pending { tx, recv_channel });
        let guard = PendingGuard {
            client: self,
            req_id,
        };
        if self.out.send(encode(&frame(req_id))).await.is_err() {
            return Err(Error::Connection("connection closed".into()));
        }
        let reply = rx
            .await
            .map_err(|_| Error::Connection("connection lost".into()));
        std::mem::forget(guard);
        reply
    }

    fn expect_ok(reply: Reply) -> Result<()> {
        match reply {
            Reply::Ok => Ok(()),
            Reply::Err(code, msg) => Err(Error::Broker(code, msg)),
            Reply::Payload(_) => Err(Error::Connection("unexpected RECV_RESULT".into())),
        }
    }

    pub async fn send(&self, channel: String, payload: Bytes, ttl_ms: u32) -> Result<()> {
        let reply = self
            .request(None, |req_id| Frame::Send {
                req_id,
                channel,
                ttl_ms,
                payload,
            })
            .await?;
        Self::expect_ok(reply)
    }

    pub async fn receive(&self, channel: String) -> Result<Bytes> {
        match self.local_id(&channel) {
            Some(local) => Ok(self.receive_local(local).await),
            None => self.receive_normal(channel).await,
        }
    }

    async fn receive_local(&self, local: &str) -> Bytes {
        loop {
            let notify = {
                let mut q = self.local.entry(local.to_owned()).or_default();
                let now = Instant::now();
                q.touched = Some(now);
                while let Some((expires, payload)) = q.items.pop_front() {
                    if expires > now {
                        return payload;
                    }
                }
                q.notify.clone()
            };
            // A DELIVER between dropping the guard and this await leaves a permit, so
            // nothing is missed. Dropping this future leaves the queue untouched.
            notify.notified().await;
        }
    }

    async fn receive_normal(&self, channel: String) -> Result<Bytes> {
        if let Some(payload) = self
            .returned
            .get_mut(&channel)
            .and_then(|mut q| q.pop_front())
        {
            return Ok(payload);
        }
        let reply = self
            .request(Some(channel.clone()), |req_id| Frame::Recv {
                req_id,
                channel,
            })
            .await?;
        match reply {
            Reply::Payload(p) => Ok(p),
            Reply::Err(code, msg) => Err(Error::Broker(code, msg)),
            Reply::Ok => Err(Error::Connection("unexpected OK to RECV".into())),
        }
    }

    pub async fn group_add(&self, group: String, channel: String) -> Result<()> {
        let reply = self
            .request(None, |req_id| Frame::GroupAdd {
                req_id,
                group,
                channel,
            })
            .await?;
        Self::expect_ok(reply)
    }

    pub async fn group_discard(&self, group: String, channel: String) -> Result<()> {
        let reply = self
            .request(None, |req_id| Frame::GroupDiscard {
                req_id,
                group,
                channel,
            })
            .await?;
        Self::expect_ok(reply)
    }

    pub async fn group_send(&self, group: String, payload: Bytes, ttl_ms: u32) -> Result<()> {
        let reply = self
            .request(None, |req_id| Frame::GroupSend {
                req_id,
                group,
                ttl_ms,
                payload,
            })
            .await?;
        Self::expect_ok(reply)
    }

    pub async fn flush(&self) -> Result<()> {
        let reply = self.request(None, |req_id| Frame::Flush { req_id }).await?;
        Self::expect_ok(reply)?;
        self.local.clear();
        self.returned.clear();
        Ok(())
    }

    pub fn pending_count(&self) -> usize {
        self.pending.len() + self.cancelled.len()
    }

    pub fn local_count(&self) -> usize {
        self.local.len()
    }

    fn on_frame(&self, frame: Frame) {
        match frame {
            Frame::Ok { req_id } => {
                // The broker's OK to a RECV_CANCEL: nothing more will come for that RECV.
                if self.cancelled.remove(&req_id).is_none() {
                    self.complete(req_id, Reply::Ok);
                }
            }
            Frame::Err {
                req_id,
                code,
                message,
            } => {
                // An ERR for a cancelled RECV (e.g. "flushed") ends it too.
                if self.cancelled.remove(&req_id).is_none() {
                    self.complete(req_id, Reply::Err(code, message));
                }
            }
            Frame::RecvResult { req_id, payload } => {
                if let Some((_, channel)) = self.cancelled.remove(&req_id) {
                    self.keep_returned(channel, payload);
                } else {
                    self.complete(req_id, Reply::Payload(payload));
                }
            }
            Frame::Deliver { local_ids, payload } => self.deliver(local_ids, payload),
            _ => {}
        }
    }

    fn complete(&self, req_id: u32, reply: Reply) {
        let Some((_, pending)) = self.pending.remove(&req_id) else {
            return;
        };
        if let Err(Reply::Payload(payload)) = pending.tx.send(reply) {
            // The caller went away right as the result arrived: keep the message.
            if let Some(channel) = pending.recv_channel {
                self.keep_returned(channel, payload);
            }
        }
    }

    fn keep_returned(&self, channel: String, payload: Bytes) {
        self.returned.entry(channel).or_default().push_back(payload);
    }

    fn deliver(&self, local_ids: Vec<String>, payload: Bytes) {
        let now = Instant::now();
        let expires = tutti_protocol::expiry_deadline(self.cfg.expiry);
        for id in local_ids {
            let mut q = self.local.entry(id).or_default();
            if q.items.len() >= self.cfg.local_capacity {
                q.items.pop_front();
                self.stats.local_dropped.fetch_add(1, Ordering::Relaxed);
            }
            q.items.push_back((expires, payload.clone()));
            q.touched.get_or_insert(now);
            q.notify.notify_one();
            self.stats.delivered.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn sweep(&self) {
        let now = Instant::now();
        let idle = self.cfg.expiry * 2;
        self.local.retain(|_, q| {
            q.items.retain(|(expires, _)| *expires > now);
            !q.items.is_empty() || q.touched.is_some_and(|t| now.duration_since(t) < idle)
        });
    }

    /// Fails every waiting request: the connection is gone.
    fn fail_pending(&self) {
        self.pending.clear(); // dropping the senders wakes callers with "connection lost"
        self.cancelled.clear();
    }
}

/// Removes a pending request if its future is dropped before the reply arrives.
struct PendingGuard<'a> {
    client: &'a Client,
    req_id: u32,
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        let Some((_, pending)) = self.client.pending.remove(&self.req_id) else {
            return; // already completed by the reader
        };
        if let Some(channel) = pending.recv_channel {
            self.client.cancelled.insert(self.req_id, channel);
            let cancel = encode(&Frame::RecvCancel {
                req_id: self.req_id,
            });
            if self.client.out.try_send(cancel).is_err() {
                // ponytail: outbound full or closed; the waiter stays at the broker and its
                // result, if any, still lands in `returned` via `cancelled`.
            }
        }
    }
}

async fn sweeper(client: Weak<Client>) {
    let mut tick = tokio::time::interval(SWEEP_EVERY);
    loop {
        tick.tick().await;
        match client.upgrade() {
            Some(c) => c.sweep(),
            None => return,
        }
    }
}

/// Connects, then runs the connection until it closes.
// ponytail: no reconnect yet (Phase 3); a lost connection stays down.
async fn connection(
    client: Weak<Client>,
    mut out_rx: mpsc::Receiver<Bytes>,
    state: watch::Sender<State>,
) {
    let Some((cfg, token, shutdown)) = client
        .upgrade()
        .map(|c| (c.cfg.clone(), c.token.clone(), c.shutdown.clone()))
    else {
        return;
    };
    let result = timeout(cfg.connect_timeout, connect(&cfg.host)).await;
    let reason = match result {
        Err(_) => format!("timed out connecting to {}", cfg.host),
        Ok(Err(e)) => format!("can't connect to {}: {e}", cfg.host),
        Ok(Ok(Stream::Tcp(s))) => {
            run(s, &cfg, &token, &client, &mut out_rx, &state, &shutdown).await
        }
        #[cfg(unix)]
        Ok(Ok(Stream::Unix(s))) => {
            run(s, &cfg, &token, &client, &mut out_rx, &state, &shutdown).await
        }
    };
    let _ = state.send(State::Down(reason));
    if let Some(c) = client.upgrade() {
        c.fail_pending();
    }
}

enum Stream {
    Tcp(tokio::net::TcpStream),
    #[cfg(unix)]
    Unix(tokio::net::UnixStream),
}

async fn connect(host: &str) -> std::io::Result<Stream> {
    if let Some(addr) = host.strip_prefix("tcp://") {
        let s = tokio::net::TcpStream::connect(addr).await?;
        s.set_nodelay(true)?;
        return Ok(Stream::Tcp(s));
    }
    #[cfg(unix)]
    if let Some(path) = host.strip_prefix("unix://") {
        return Ok(Stream::Unix(tokio::net::UnixStream::connect(path).await?));
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        format!("unsupported host {host:?}: use tcp://host:port or unix:///path"),
    ))
}

/// Handshake, then the read/write loop. Returns why the connection ended.
async fn run<S>(
    stream: S,
    cfg: &Config,
    token: &str,
    client: &Weak<Client>,
    out_rx: &mut mpsc::Receiver<Bytes>,
    state: &watch::Sender<State>,
    shutdown: &CancellationToken,
) -> String
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut framed = Framed::new(stream, codec(DEFAULT_MAX_FRAME_LENGTH));
    macro_rules! next_frame {
        () => {
            match framed.next().await {
                Some(Ok(body)) => decode(&body.freeze()),
                Some(Err(e)) => return format!("read failed: {e}"),
                None => return "broker closed the connection".into(),
            }
        };
    }
    match next_frame!() {
        Ok(Frame::Challenge {
            version: PROTOCOL_VERSION,
            ..
        }) => {}
        other => return format!("expected CHALLENGE, got {other:?}"),
    }
    let hello = Frame::Hello {
        version: PROTOCOL_VERSION,
        proc_key: format!("{token}!"),
        auth: Bytes::new(),
    };
    if let Err(e) = framed.send(encode(&hello)).await {
        return format!("write failed: {e}");
    }
    let (max_frame_length, heartbeat_ms) = match next_frame!() {
        Ok(Frame::Welcome {
            max_frame_length,
            heartbeat_ms,
            ..
        }) => (max_frame_length, heartbeat_ms),
        Ok(Frame::Goodbye { reason }) => return format!("broker refused the connection: {reason}"),
        other => return format!("expected WELCOME, got {other:?}"),
    };
    framed
        .codec_mut()
        .set_max_frame_length(max_frame_length as usize);
    let heartbeat =
        Duration::from_millis(u64::from(cfg.heartbeat_ms.unwrap_or(heartbeat_ms).max(1)));
    let _ = state.send(State::Up);

    let (mut sink, mut source) = framed.split();
    let mut ping = tokio::time::interval(heartbeat);
    let mut last_inbound = Instant::now();
    let mut nonce = 0u64;
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return "client closed".into(),
            frame = out_rx.recv() => {
                let Some(frame) = frame else { return "client dropped".into() };
                if sink.feed(frame).await.is_err() {
                    return "write failed".into();
                }
                while let Ok(more) = out_rx.try_recv() {
                    if sink.feed(more).await.is_err() {
                        return "write failed".into();
                    }
                }
                if sink.flush().await.is_err() {
                    return "write failed".into();
                }
            }
            body = source.next() => {
                let body = match body {
                    Some(Ok(body)) => body.freeze(),
                    Some(Err(e)) => return format!("read failed: {e}"),
                    None => return "broker closed the connection".into(),
                };
                last_inbound = Instant::now();
                match decode(&body) {
                    Ok(Frame::Goodbye { reason }) => return format!("broker said goodbye: {reason}"),
                    Ok(frame) => match client.upgrade() {
                        Some(c) => c.on_frame(frame),
                        None => return "client dropped".into(),
                    },
                    Err(e) => return format!("bad frame from broker: {e}"),
                }
            }
            _ = ping.tick() => {
                if last_inbound.elapsed() > heartbeat * 3 {
                    return "broker heartbeat timed out".into();
                }
                nonce += 1;
                if sink.send(encode(&Frame::Ping { nonce })).await.is_err() {
                    return "write failed".into();
                }
            }
        }
    }
}
