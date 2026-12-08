//! The Rust side of a Tutti client: one connection per process, request bookkeeping,
//! and the local queues of this process's specific channels. No Python here.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use bytes::Bytes;
use dashmap::{DashMap, DashSet};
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
const BACKOFF_BASE: Duration = Duration::from_millis(50);
const BACKOFF_MAX: Duration = Duration::from_secs(2);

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
    /// TLS for `tcp://` hosts.
    pub tls: Option<crate::tls::Tls>,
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
    /// Not connected yet, or reconnecting; holds why the last attempt failed.
    Connecting(Option<String>),
    Up,
    /// `close()` was called.
    Closed,
}

#[derive(Debug, Default)]
pub struct Stats {
    pub local_dropped: AtomicU64,
    pub delivered: AtomicU64,
    /// Successful handshakes: 1 after the first connect, +1 per reconnect.
    pub connects: AtomicU64,
}

pub struct Client {
    cfg: Config,
    /// Our process token; our process key is `{token}!`.
    token: String,
    /// Frames for the broker, tagged with the connection generation they were made for.
    out: mpsc::Sender<(u64, Bytes)>,
    state: watch::Receiver<State>,
    /// Bumped each time a connection ends. Frames and pending requests of an older
    /// generation belong to a connection that's gone: the broker never saw them.
    generation: AtomicU64,
    next_req: AtomicU32,
    pending: DashMap<u32, Pending>,
    /// RECVs whose caller went away: req_id → channel, until the broker confirms RECV_CANCEL.
    cancelled: DashMap<u32, String>,
    /// RECV results that arrived for a caller that had gone away, served to the next receive.
    returned: DashMap<String, VecDeque<Bytes>>,
    local: DashMap<String, LocalQueue>,
    /// Groups our own specific channels joined, re-added when the broker restarts.
    memberships: DashSet<(String, String)>,
    pub stats: Stats,
    /// Stops the connection task.
    shutdown: CancellationToken,
    /// Drops the current connection (it reconnects with the same key): for tests.
    bounce: Arc<Notify>,
    /// How long to stay away after a bounce, in milliseconds.
    bounce_hold_ms: AtomicU64,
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
        let (state_tx, state) = watch::channel(State::Connecting(None));
        let client = Arc::new(Self {
            cfg,
            // Same shape as channels_redis' client_prefix: uuid4().hex.
            token: random_hex(16),
            out,
            state,
            generation: AtomicU64::new(0),
            next_req: AtomicU32::new(1),
            pending: DashMap::new(),
            cancelled: DashMap::new(),
            returned: DashMap::new(),
            local: DashMap::new(),
            memberships: DashSet::new(),
            stats: Stats::default(),
            shutdown: CancellationToken::new(),
            bounce: Arc::new(Notify::new()),
            bounce_hold_ms: AtomicU64::new(0),
        });
        tokio::spawn(connection(Arc::downgrade(&client), out_rx, state_tx));
        tokio::spawn(sweeper(Arc::downgrade(&client)));
        client
    }

    /// `f"{prefix}.{token}!{uuid hex}"`, as channels_redis names specific channels.
    pub fn channel_name(&self, prefix: &str) -> String {
        format!("{prefix}.{}!{}", self.token, random_hex(16))
    }

    /// A new specific channel, once the broker knows this process: a message sent to it
    /// before then would have nowhere to go.
    pub async fn new_channel(&self, prefix: &str) -> Result<String> {
        self.wait_up().await?;
        Ok(self.channel_name(prefix))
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

    /// Drops the connection as a network failure would; it reconnects with the same
    /// process key. Returns once the socket is closed. For tests.
    pub async fn bounce(&self, hold: Duration) {
        let ms = u64::try_from(hold.as_millis()).unwrap_or(u64::MAX);
        self.bounce_hold_ms.store(ms, Ordering::SeqCst);
        self.bounce.notify_one();
        let mut state = self.state.clone();
        let _ = state.wait_for(|s| !matches!(s, State::Up)).await;
    }

    /// Waits for a connection, for up to `connect_timeout`.
    async fn wait_up(&self) -> Result<()> {
        let mut state = self.state.clone();
        let wait = async move {
            state
                .wait_for(|s| !matches!(s, State::Connecting(_)))
                .await
                .map(|s| s.clone())
        };
        match timeout(self.cfg.connect_timeout, wait).await {
            Err(_) => {
                let why = match &*self.state.borrow() {
                    State::Connecting(Some(why)) => format!(": {why}"),
                    _ => String::new(),
                };
                Err(Error::Connection(format!(
                    "can't reach the broker at {}{why}",
                    self.cfg.host
                )))
            }
            Ok(Err(_) | Ok(State::Closed)) => Err(Error::Connection("client closed".into())),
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
    ///
    /// If the connection drops first, a RECV is sent again on the next connection (no
    /// message was taken for it); anything else fails with a connection error, since the
    /// broker may or may not have acted on it.
    async fn request(
        &self,
        recv_channel: Option<String>,
        frame: impl Fn(u32) -> Frame,
    ) -> Result<Reply> {
        loop {
            self.wait_up().await?;
            let generation = self.generation.load(Ordering::SeqCst);
            let req_id = self.alloc_req_id();
            let (tx, rx) = oneshot::channel();
            self.pending.insert(
                req_id,
                Pending {
                    tx,
                    recv_channel: recv_channel.clone(),
                },
            );
            let mut guard = PendingGuard {
                client: self,
                req_id,
                generation,
                rx: Some(rx),
                recv_channel: recv_channel.as_deref(),
            };
            if self.generation.load(Ordering::SeqCst) != generation {
                continue; // the connection dropped meanwhile; the guard cleans up
            }
            if self
                .out
                .send((generation, encode(&frame(req_id))))
                .await
                .is_err()
            {
                return Err(Error::Connection("client closed".into()));
            }
            let reply = match guard.rx.as_mut() {
                Some(rx) => rx.await,
                None => continue,
            };
            guard.rx = None; // answered (or failed): nothing for the guard to do
            if let Ok(reply) = reply {
                return Ok(reply);
            }
            // The connection dropped: `fail_pending` removed our entry.
            if recv_channel.is_none() {
                return Err(Error::Connection("connection lost".into()));
            }
        }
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
                channel: channel.clone(),
                ttl_ms,
                payload: payload.clone(),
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
                channel: channel.clone(),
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
                group: group.clone(),
                channel: channel.clone(),
            })
            .await?;
        Self::expect_ok(reply)?;
        if self.local_id(&channel).is_some() {
            self.memberships.insert((group, channel));
        }
        Ok(())
    }

    pub async fn group_discard(&self, group: String, channel: String) -> Result<()> {
        let membership = (group, channel);
        self.memberships.remove(&membership);
        let (group, channel) = membership;
        let reply = self
            .request(None, |req_id| Frame::GroupDiscard {
                req_id,
                group: group.clone(),
                channel: channel.clone(),
            })
            .await?;
        Self::expect_ok(reply)
    }

    pub async fn group_send(&self, group: String, payload: Bytes, ttl_ms: u32) -> Result<()> {
        let reply = self
            .request(None, |req_id| Frame::GroupSend {
                req_id,
                group: group.clone(),
                ttl_ms,
                payload: payload.clone(),
            })
            .await?;
        Self::expect_ok(reply)
    }

    pub async fn flush(&self) -> Result<()> {
        let reply = self.request(None, |req_id| Frame::Flush { req_id }).await?;
        Self::expect_ok(reply)?;
        self.local.clear();
        self.returned.clear();
        self.memberships.clear();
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

    /// Puts a received message back at the front of its channel, for a caller that went
    /// away right as it arrived: the next `receive` gets it.
    pub fn put_back(&self, channel: &str, payload: Bytes) {
        match self.local_id(channel) {
            Some(local) => {
                let mut q = self.local.entry(local.to_owned()).or_default();
                let expires = tutti_protocol::expiry_deadline(self.cfg.expiry);
                q.items.push_front((expires, payload));
                q.notify.notify_one();
            }
            None => self
                .returned
                .entry(channel.to_owned())
                .or_default()
                .push_front(payload),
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

    /// Re-adds our memberships after a broker restart, which lost them. Best effort.
    async fn refresh_memberships(&self) {
        let memberships: Vec<_> = self.memberships.iter().map(|m| m.clone()).collect();
        for (group, channel) in memberships {
            let _ = self.group_add(group, channel).await;
        }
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
    generation: u64,
    /// The reply's receiving end, until the request has read it.
    rx: Option<oneshot::Receiver<Reply>>,
    recv_channel: Option<&'a str>,
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        let c = self.client;
        let Some(mut rx) = self.rx.take() else {
            return; // the request read its reply
        };
        // Mark a RECV cancelled before removing it from `pending`: the reader checks
        // `cancelled` first, so a result arriving in between lands in `returned`.
        if let Some(channel) = self.recv_channel {
            c.cancelled.insert(self.req_id, channel.to_owned());
        }
        if c.pending.remove(&self.req_id).is_none() {
            // Completed by the reader, but dropped before reading it: a received
            // message would die in the channel, so put it back.
            c.cancelled.remove(&self.req_id);
            if let (Ok(Reply::Payload(payload)), Some(channel)) = (rx.try_recv(), self.recv_channel)
            {
                c.put_back(channel, payload);
            }
            return;
        }
        if self.recv_channel.is_none() {
            return;
        }
        if c.generation.load(Ordering::SeqCst) != self.generation {
            // That connection is gone, and its broker-side waiter with it. A disconnect
            // after this check clears `cancelled` itself.
            c.cancelled.remove(&self.req_id);
            return;
        }
        let cancel = encode(&Frame::RecvCancel {
            req_id: self.req_id,
        });
        if c.out.try_send((self.generation, cancel)).is_err() {
            // ponytail: outbound full or closed; the waiter stays at the broker and its
            // result, if any, still lands in `returned` via `cancelled`.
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

/// Connects, runs the connection, and reconnects with backoff until `close()`.
async fn connection(
    client: Weak<Client>,
    mut out_rx: mpsc::Receiver<(u64, Bytes)>,
    state: watch::Sender<State>,
) {
    let Some((cfg, token, shutdown, bounce)) = client.upgrade().map(|c| {
        (
            c.cfg.clone(),
            c.token.clone(),
            c.shutdown.clone(),
            c.bounce.clone(),
        )
    }) else {
        return;
    };
    let mut server_id = None;
    let mut attempt = 0u32;
    loop {
        let mut link = Link {
            cfg: &cfg,
            token: &token,
            client: &client,
            out_rx: &mut out_rx,
            state: &state,
            server_id: &mut server_id,
            bounce: &bounce,
            up: false,
        };
        let reason = tokio::select! {
            () = shutdown.cancelled() => String::new(),
            reason = link.connect_and_run() => reason,
        };
        let was_up = link.up;
        let Some(c) = client.upgrade().filter(|_| !shutdown.is_cancelled()) else {
            let _ = state.send(State::Closed);
            if let Some(c) = client.upgrade() {
                c.fail_pending();
            }
            return;
        };
        // Order matters: requests check the generation after registering (see `request`).
        c.generation.fetch_add(1, Ordering::SeqCst);
        let _ = state.send(State::Connecting(Some(reason)));
        c.fail_pending();
        let hold = Duration::from_millis(c.bounce_hold_ms.swap(0, Ordering::SeqCst));
        drop(c);
        attempt = if was_up { 0 } else { attempt.saturating_add(1) };
        tokio::select! {
            () = shutdown.cancelled() => {}
            () = tokio::time::sleep(backoff(attempt).max(hold)) => {}
        }
    }
}

/// 50 ms × 2ⁿ, capped at 2 s, with jitter (half to all of it). No wait on attempt 0.
fn backoff(attempt: u32) -> Duration {
    if attempt == 0 {
        return Duration::ZERO;
    }
    let full = BACKOFF_BASE
        .saturating_mul(1 << attempt.min(16))
        .min(BACKOFF_MAX);
    let mut r = [0u8; 4];
    let _ = getrandom::fill(&mut r);
    let jitter = f64::from(u32::from_le_bytes(r)) / f64::from(u32::MAX);
    full.mul_f64(0.5 + jitter / 2.0)
}

enum Stream {
    Tcp(tokio::net::TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>),
    #[cfg(unix)]
    Unix(tokio::net::UnixStream),
}

async fn connect(host: &str, tls: Option<&crate::tls::Tls>) -> std::io::Result<Stream> {
    if let Some(addr) = host.strip_prefix("tcp://") {
        let s = tokio::net::TcpStream::connect(addr).await?;
        s.set_nodelay(true)?;
        return Ok(match tls {
            Some(tls) => Stream::Tls(Box::new(tls.connect(addr, s).await?)),
            None => Stream::Tcp(s),
        });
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

struct Link<'a> {
    cfg: &'a Config,
    token: &'a str,
    client: &'a Weak<Client>,
    out_rx: &'a mut mpsc::Receiver<(u64, Bytes)>,
    state: &'a watch::Sender<State>,
    /// The broker's id from the last WELCOME: a new id means the broker restarted.
    server_id: &'a mut Option<String>,
    bounce: &'a Notify,
    /// Set once the handshake succeeds.
    up: bool,
}

impl Link<'_> {
    /// Connects and runs one connection. Returns why it ended.
    async fn connect_and_run(&mut self) -> String {
        let host = &self.cfg.host;
        match timeout(
            self.cfg.connect_timeout,
            connect(host, self.cfg.tls.as_ref()),
        )
        .await
        {
            Err(_) => format!("timed out connecting to {host}"),
            Ok(Err(e)) => format!("can't connect to {host}: {e}"),
            Ok(Ok(Stream::Tcp(s))) => self.run(s).await,
            Ok(Ok(Stream::Tls(s))) => self.run(s).await,
            #[cfg(unix)]
            Ok(Ok(Stream::Unix(s))) => self.run(s).await,
        }
    }

    /// Handshake, then the read/write loop. Returns why the connection ended.
    async fn run<S>(&mut self, stream: S) -> String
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
            proc_key: format!("{}!", self.token),
            auth: Bytes::new(),
        };
        if let Err(e) = framed.send(encode(&hello)).await {
            return format!("write failed: {e}");
        }
        let (server_id, max_frame_length, heartbeat_ms) = match next_frame!() {
            Ok(Frame::Welcome {
                server_id,
                max_frame_length,
                heartbeat_ms,
            }) => (server_id, max_frame_length, heartbeat_ms),
            // ponytail: on `proc_key_in_use` we keep our key and retry: the broker drops
            // the old connection within 3 heartbeats, and a new key would orphan every
            // specific channel this process has handed out.
            Ok(Frame::Goodbye { reason }) => {
                return format!("broker refused the connection: {reason}")
            }
            other => return format!("expected WELCOME, got {other:?}"),
        };
        framed
            .codec_mut()
            .set_max_frame_length(max_frame_length as usize);
        let heartbeat = Duration::from_millis(u64::from(
            self.cfg.heartbeat_ms.unwrap_or(heartbeat_ms).max(1),
        ));
        let Some(client) = self.client.upgrade() else {
            return "client dropped".into();
        };
        let generation = client.generation.load(Ordering::SeqCst);
        let restarted = self
            .server_id
            .replace(server_id.clone())
            .is_some_and(|old| old != server_id);
        client.stats.connects.fetch_add(1, Ordering::Relaxed);
        self.up = true;
        let _ = self.state.send(State::Up);
        if restarted {
            let c = client.clone();
            tokio::spawn(async move { c.refresh_memberships().await });
        }
        drop(client);

        let (mut sink, mut source) = framed.split();
        let mut ping = tokio::time::interval(heartbeat);
        let mut last_inbound = Instant::now();
        let mut nonce = 0u64;
        loop {
            tokio::select! {
                () = self.bounce.notified() => return "bounced".into(),
                frame = self.out_rx.recv() => {
                    let Some(first) = frame else { return "client dropped".into() };
                    let mut next = Some(first);
                    while let Some((frame_generation, frame)) = next {
                        // Frames made for an older connection: their requests have failed
                        // or will retry.
                        if frame_generation == generation && sink.feed(frame).await.is_err() {
                            return "write failed".into();
                        }
                        next = self.out_rx.try_recv().ok();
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
                        Ok(Frame::Goodbye { reason }) => {
                            return format!("broker said goodbye: {reason}")
                        }
                        Ok(frame) => match self.client.upgrade() {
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
}
