use std::collections::VecDeque;
use std::fmt::Write as _;
use std::future::Future;
use std::hash::{BuildHasher, RandomState};
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use bytes::Bytes;
use dashmap::mapref::entry::Entry;
use dashmap::{DashMap, DashSet};
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{mpsc, oneshot, watch, Notify};
use tokio::time::{timeout, MissedTickBehavior};
use tokio_util::codec::{Framed, LengthDelimitedCodec};
use tokio_util::sync::CancellationToken;
use tutti_protocol::names::{is_valid_wire_group, split_specific, MAX_WIRE_NAME_LENGTH};
use tutti_protocol::{
    codec, decode, encode, ErrorCode, Frame, DEFAULT_MAX_FRAME_LENGTH, PROTOCOL_VERSION,
};

#[cfg(test)]
mod tests;

const OUTBOUND_CAPACITY: usize = 10_000;
/// Most queued frames written per flush.
const WRITE_BATCH: usize = 256;
/// The largest `max_frame_length` taken from a broker's WELCOME.
const MAX_FRAME_LENGTH_CEILING: u32 = 64 * 1024 * 1024;
const MIN_HEARTBEAT: Duration = Duration::from_millis(100);
/// How long a request other than RECV waits for its reply.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const SWEEP_EVERY: Duration = Duration::from_secs(1);
const BACKOFF_BASE: Duration = Duration::from_millis(50);
const BACKOFF_MAX: Duration = Duration::from_secs(2);
/// Hex digits in a specific channel's local id: a random half, then its keyed hash.
const LOCAL_ID_LEN: usize = 32;

#[derive(Debug, Clone)]
pub struct Config {
    pub host: String,
    /// Message expiry: the TTL of local messages, and the idle time before an empty
    /// local queue is dropped (twice this).
    pub expiry: Duration,
    /// Capacity of each local (specific) channel; the oldest message is dropped when full.
    pub local_capacity: usize,
    pub connect_timeout: Duration,
    /// Lowers the heartbeat interval announced by the broker (at least 100 ms).
    pub heartbeat_ms: Option<u32>,
    /// TLS for `tcp://` hosts.
    pub tls: Option<crate::tls::Tls>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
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
    Connecting(Option<String>),
    Up,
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
    /// `token!`: specific channels named `[prefix.]token!local_id` are ours.
    proc_key: String,
    out: mpsc::Sender<(u64, Bytes)>,
    state: watch::Receiver<State>,
    generation: AtomicU64,
    next_req: AtomicU32,
    /// The broker's `max_frame_length`, from its last WELCOME.
    max_frame_length: AtomicU32,
    pending: DashMap<u32, Pending>,
    cancelled: DashMap<u32, String>,
    returned: DashMap<String, VecDeque<Bytes>>,
    local: DashMap<String, LocalQueue>,
    memberships: DashSet<(String, String)>,
    /// Keys the hash in local ids, so DELIVERs for ids never handed out are ignored.
    id_key: RandomState,
    pub stats: Stats,
    shutdown: CancellationToken,
    bounce: Arc<Notify>,
    bounce_hold_ms: AtomicU64,
}

fn random_hex(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    getrandom::fill(&mut buf).expect("system randomness unavailable");
    buf.iter()
        .fold(String::with_capacity(bytes * 2), |mut hex, b| {
            let _ = write!(hex, "{b:02x}");
            hex
        })
}

impl Client {
    /// Creates the client and starts connecting in the background. Must run inside the
    /// tokio runtime.
    pub fn start(cfg: Config) -> Arc<Self> {
        let (host, tls) = (cfg.host.clone(), cfg.tls.clone());
        let dial: Dial = Arc::new(move || {
            let (host, tls) = (host.clone(), tls.clone());
            Box::pin(async move { connect(&host, tls.as_ref()).await })
        });
        Self::start_with(cfg, dial)
    }

    fn start_with(cfg: Config, dial: Dial) -> Arc<Self> {
        let (out, out_rx) = mpsc::channel(OUTBOUND_CAPACITY);
        let (state_tx, state) = watch::channel(State::Connecting(None));
        let client = Arc::new(Self {
            cfg,
            // Same shape as channels_redis' client_prefix: uuid4().hex.
            proc_key: random_hex(16) + "!",
            out,
            state,
            generation: AtomicU64::new(0),
            next_req: AtomicU32::new(1),
            max_frame_length: AtomicU32::new(DEFAULT_MAX_FRAME_LENGTH),
            pending: DashMap::new(),
            cancelled: DashMap::new(),
            returned: DashMap::new(),
            local: DashMap::new(),
            memberships: DashSet::new(),
            id_key: RandomState::new(),
            stats: Stats::default(),
            shutdown: CancellationToken::new(),
            bounce: Arc::new(Notify::new()),
            bounce_hold_ms: AtomicU64::new(0),
        });
        tokio::spawn(connection(Arc::downgrade(&client), dial, out_rx, state_tx));
        tokio::spawn(sweeper(Arc::downgrade(&client)));
        client
    }

    /// `f"{prefix}.{token}!{uuid hex}"`, as channels_redis names specific channels.
    pub fn channel_name(&self, prefix: &str) -> String {
        let mut r = [0u8; 8];
        getrandom::fill(&mut r).expect("system randomness unavailable");
        let r = u64::from_le_bytes(r);
        format!(
            "{prefix}.{}{r:016x}{:016x}",
            self.proc_key,
            self.id_key.hash_one(r)
        )
    }

    /// True if `channel_name(prefix)` makes a valid channel name.
    pub fn is_valid_prefix(&self, prefix: &str) -> bool {
        let len = prefix.len() + 1 + self.proc_key.len() + LOCAL_ID_LEN;
        len <= MAX_WIRE_NAME_LENGTH && (prefix.is_empty() || is_valid_wire_group(prefix))
    }

    /// True for a local id that `channel_name` made: random half, then its keyed hash.
    fn handed_out(&self, local: &str) -> bool {
        let lower_hex = |s: &str| s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
        if local.len() != LOCAL_ID_LEN || !lower_hex(local) {
            return false;
        }
        let (r, mac) = local.split_at(LOCAL_ID_LEN / 2);
        matches!(
            (u64::from_str_radix(r, 16), u64::from_str_radix(mac, 16)),
            (Ok(r), Ok(mac)) if self.id_key.hash_one(r) == mac
        )
    }

    /// A new specific channel, once the broker knows this process: a message sent to it
    /// before then would have nowhere to go.
    pub async fn new_channel(&self, prefix: &str) -> Result<String> {
        self.wait_up().await?;
        Ok(self.channel_name(prefix))
    }

    pub fn proc_key(&self) -> &str {
        &self.proc_key
    }

    pub fn owns(&self, channel: &str) -> bool {
        self.local_id(channel).is_some()
    }

    fn local_id<'a>(&self, channel: &'a str) -> Option<&'a str> {
        split_specific(channel)
            .filter(|(key, _)| *key == self.proc_key)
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

    async fn wait_up(&self) -> Result<()> {
        if matches!(*self.state.borrow(), State::Up) {
            return Ok(());
        }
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

    /// Adds `pending` under a free request id, and returns the id.
    fn insert_pending(&self, pending: Pending) -> u32 {
        loop {
            let id = self.next_req.fetch_add(1, Ordering::Relaxed);
            if id == 0 || self.cancelled.contains_key(&id) {
                continue;
            }
            if let Entry::Vacant(slot) = self.pending.entry(id) {
                slot.insert(pending);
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
    async fn request(&self, recv_channel: Option<&str>, frame: &mut Frame) -> Result<Reply> {
        loop {
            self.wait_up().await?;
            let generation = self.generation.load(Ordering::SeqCst);
            let (tx, rx) = oneshot::channel();
            let req_id = self.insert_pending(Pending {
                tx,
                recv_channel: recv_channel.map(str::to_owned),
            });
            set_req_id(frame, req_id);
            let body = encode(frame);
            let max = self.max_frame_length.load(Ordering::Relaxed) as usize;
            if body.len() > max {
                self.pending.remove(&req_id);
                // The codec would refuse it and drop the connection, failing every
                // other request in flight with it.
                return Err(Error::Connection(format!(
                    "frame of {} bytes is over the broker's max_frame_length ({max})",
                    body.len()
                )));
            }
            let mut guard = PendingGuard {
                client: self,
                req_id,
                generation,
                rx,
                answered: false,
                recv_channel,
            };
            // A reconnect may have cleared `pending` since `generation` was read. Then the
            // next connection would send the frame with no one waiting for its reply.
            // The connection is not Up again until it has cleared `pending`, so check Up
            // first, then that the entry survived.
            if self.generation.load(Ordering::SeqCst) != generation
                || !matches!(*self.state.borrow(), State::Up)
                || !self.pending.contains_key(&req_id)
            {
                continue;
            }
            let exchange = async {
                if self.out.send((generation, body)).await.is_err() {
                    return Err(Error::Connection("client closed".into()));
                }
                Ok((&mut guard.rx).await)
            };
            // A RECV waits for a message as long as it takes.
            let reply = if recv_channel.is_some() {
                exchange.await?
            } else {
                timeout(REQUEST_TIMEOUT, exchange).await.map_err(|_| {
                    Error::Connection(format!("no reply from the broker in {REQUEST_TIMEOUT:?}"))
                })??
            };
            guard.answered = true;
            if let Ok(reply) = reply {
                return Ok(reply);
            }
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
        let mut frame = Frame::Send {
            req_id: 0,
            channel,
            ttl_ms,
            payload,
        };
        Self::expect_ok(self.request(None, &mut frame).await?)
    }

    pub async fn receive(&self, channel: &str) -> Result<Bytes> {
        match self.local_id(channel) {
            Some(local) => Ok(self.receive_local(local).await),
            None => self.receive_normal(channel).await,
        }
    }

    /// A message already here for `channel`, without waiting: from a specific channel's
    /// local queue, or one put back on a normal channel.
    pub fn try_receive_now(&self, channel: &str) -> Option<Bytes> {
        let Some(local) = self.local_id(channel) else {
            return self.take_returned(channel);
        };
        let mut q = self.local.get_mut(local)?;
        let now = Instant::now();
        q.touched = Some(now);
        while let Some((expires, payload)) = q.items.pop_front() {
            if expires > now {
                return Some(payload);
            }
        }
        None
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

    async fn receive_normal(&self, channel: &str) -> Result<Bytes> {
        if let Some(payload) = self.take_returned(channel) {
            return Ok(payload);
        }
        let mut frame = Frame::Recv {
            req_id: 0,
            channel: channel.to_owned(),
        };
        match self.request(Some(channel), &mut frame).await? {
            Reply::Payload(p) => Ok(p),
            Reply::Err(code, msg) => Err(Error::Broker(code, msg)),
            Reply::Ok => Err(Error::Connection("unexpected OK to RECV".into())),
        }
    }

    pub async fn group_add(&self, group: String, channel: String) -> Result<()> {
        let mut frame = Frame::GroupAdd {
            req_id: 0,
            group,
            channel,
        };
        Self::expect_ok(self.request(None, &mut frame).await?)?;
        if let Frame::GroupAdd { group, channel, .. } = frame {
            if self.local_id(&channel).is_some() {
                self.memberships.insert((group, channel));
            }
        }
        Ok(())
    }

    pub async fn group_discard(&self, group: String, channel: String) -> Result<()> {
        let membership = (group, channel);
        self.memberships.remove(&membership);
        let (group, channel) = membership;
        let mut frame = Frame::GroupDiscard {
            req_id: 0,
            group,
            channel,
        };
        Self::expect_ok(self.request(None, &mut frame).await?)
    }

    pub async fn group_send(&self, group: String, payload: Bytes, ttl_ms: u32) -> Result<()> {
        let mut frame = Frame::GroupSend {
            req_id: 0,
            group,
            ttl_ms,
            payload,
        };
        Self::expect_ok(self.request(None, &mut frame).await?)
    }

    pub async fn flush(&self) -> Result<()> {
        let mut frame = Frame::Flush { req_id: 0 };
        Self::expect_ok(self.request(None, &mut frame).await?)?;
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
                if self.cancelled.remove(&req_id).is_none() {
                    self.complete(req_id, Reply::Ok);
                }
            }
            Frame::Err {
                req_id,
                code,
                message,
            } => {
                if self.cancelled.remove(&req_id).is_none() {
                    self.complete(req_id, Reply::Err(code, message));
                }
            }
            Frame::RecvResult { req_id, payload } => {
                if let Some((_, channel)) = self.cancelled.remove(&req_id) {
                    self.keep_returned(channel, payload);
                } else if let Some(Reply::Payload(payload)) =
                    self.complete(req_id, Reply::Payload(payload))
                {
                    // A `PendingGuard` marked it cancelled, then took it from `pending`,
                    // between our two lookups. Its entry stays for the RECV_CANCEL's OK.
                    if let Some(channel) = self.cancelled.get(&req_id).map(|c| c.clone()) {
                        self.keep_returned(channel, payload);
                    }
                }
            }
            Frame::Deliver { local_ids, payload } => self.deliver(local_ids, &payload),
            _ => {}
        }
    }

    /// Hands `reply` to its waiting request. Gives it back if the request isn't pending.
    fn complete(&self, req_id: u32, reply: Reply) -> Option<Reply> {
        let Some((_, pending)) = self.pending.remove(&req_id) else {
            return Some(reply);
        };
        if let Err(Reply::Payload(payload)) = pending.tx.send(reply) {
            if let Some(channel) = pending.recv_channel {
                self.keep_returned(channel, payload);
            }
        }
        None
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

    /// The oldest message put back on a normal channel, dropping its queue once empty:
    /// a process may put back on many channel names over its life.
    fn take_returned(&self, channel: &str) -> Option<Bytes> {
        let mut q = self.returned.get_mut(channel)?;
        let payload = q.pop_front();
        if q.is_empty() {
            drop(q);
            self.returned.remove_if(channel, |_, q| q.is_empty());
        }
        payload
    }

    fn keep_returned(&self, channel: String, payload: Bytes) {
        let mut q = self.returned.entry(channel).or_default();
        if q.len() >= self.cfg.local_capacity {
            q.pop_front();
            self.stats.local_dropped.fetch_add(1, Ordering::Relaxed);
        }
        q.push_back(payload);
    }

    fn deliver(&self, local_ids: Vec<String>, payload: &Bytes) {
        let now = Instant::now();
        let expires = tutti_protocol::expiry_deadline(self.cfg.expiry);
        let mut delivered = 0;
        for id in local_ids {
            // A queue for any other id is one the app asked for.
            if !self.local.contains_key(&id) && !self.handed_out(&id) {
                continue;
            }
            let mut q = self.local.entry(id).or_default();
            if q.items.len() >= self.cfg.local_capacity {
                q.items.pop_front();
                self.stats.local_dropped.fetch_add(1, Ordering::Relaxed);
            }
            q.items.push_back((expires, payload.clone()));
            q.touched.get_or_insert(now);
            q.notify.notify_one();
            delivered += 1;
        }
        self.stats.delivered.fetch_add(delivered, Ordering::Relaxed);
    }

    fn sweep(&self) {
        let now = Instant::now();
        let idle = self.cfg.expiry * 2;
        self.local.retain(|_, q| {
            q.items.retain(|(expires, _)| *expires > now);
            !q.items.is_empty()
                || q.touched.is_some_and(|t| now.duration_since(t) < idle)
                || Arc::strong_count(&q.notify) > 1 // a receiver is waiting
        });
    }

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

fn set_req_id(frame: &mut Frame, id: u32) {
    match frame {
        Frame::Send { req_id, .. }
        | Frame::Recv { req_id, .. }
        | Frame::GroupAdd { req_id, .. }
        | Frame::GroupDiscard { req_id, .. }
        | Frame::GroupSend { req_id, .. }
        | Frame::Flush { req_id } => *req_id = id,
        _ => unreachable!("not a request frame"),
    }
}

/// Removes a pending request if its future is dropped before the reply arrives.
struct PendingGuard<'a> {
    client: &'a Client,
    req_id: u32,
    generation: u64,
    rx: oneshot::Receiver<Reply>,
    /// The request read its reply.
    answered: bool,
    recv_channel: Option<&'a str>,
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        let c = self.client;
        if self.answered {
            return;
        }
        // Mark a RECV cancelled before removing it from `pending`: the reader checks
        // `cancelled` first, so a result arriving in between lands in `returned`.
        if let Some(channel) = self.recv_channel {
            c.cancelled.insert(self.req_id, channel.to_owned());
        }
        if c.pending.remove(&self.req_id).is_none() {
            // Completed by the reader, but dropped before reading it: a received
            // message would die in the channel, so put it back.
            c.cancelled.remove(&self.req_id);
            if let (Ok(Reply::Payload(payload)), Some(channel)) =
                (self.rx.try_recv(), self.recv_channel)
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
        let cancel = (
            self.generation,
            encode(&Frame::RecvCancel {
                req_id: self.req_id,
            }),
        );
        // Queued behind its RECV: ahead of it, the broker would cancel nothing and keep
        // the waiter.
        if let Err(mpsc::error::TrySendError::Full(cancel)) = c.out.try_send(cancel) {
            if let Ok(rt) = tokio::runtime::Handle::try_current() {
                let out = c.out.clone();
                rt.spawn(async move { out.send(cancel).await });
            }
        }
    }
}

async fn sweeper(client: Weak<Client>) {
    let mut tick = tokio::time::interval(SWEEP_EVERY);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        match client.upgrade() {
            Some(c) => c.sweep(),
            None => return,
        }
    }
}

async fn connection(
    client: Weak<Client>,
    dial: Dial,
    mut out_rx: mpsc::Receiver<(u64, Bytes)>,
    state: watch::Sender<State>,
) {
    let Some((cfg, proc_key, shutdown, bounce)) = client.upgrade().map(|c| {
        (
            c.cfg.clone(),
            c.proc_key.clone(),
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
            dial: &dial,
            proc_key: &proc_key,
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
        // Leave Up before moving to the next generation: a request that read the new
        // generation then sees it's not Up (see `request`).
        let _ = state.send(State::Connecting(Some(reason)));
        c.generation.fetch_add(1, Ordering::SeqCst);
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

trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}

type Stream = Box<dyn Io>;
type Dial =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = std::io::Result<Stream>> + Send>> + Send + Sync>;

async fn connect(host: &str, tls: Option<&crate::tls::Tls>) -> std::io::Result<Stream> {
    if let Some(addr) = host.strip_prefix("tcp://") {
        let s = tokio::net::TcpStream::connect(addr).await?;
        s.set_nodelay(true)?;
        return Ok(match tls {
            Some(tls) => Box::new(tls.connect(addr, s).await?),
            None => Box::new(s),
        });
    }
    #[cfg(unix)]
    if let Some(path) = host.strip_prefix("unix://") {
        return Ok(Box::new(tokio::net::UnixStream::connect(path).await?));
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        format!("unsupported host {host:?}: use tcp://host:port or unix:///path"),
    ))
}

struct Link<'a> {
    cfg: &'a Config,
    dial: &'a Dial,
    proc_key: &'a str,
    client: &'a Weak<Client>,
    out_rx: &'a mut mpsc::Receiver<(u64, Bytes)>,
    state: &'a watch::Sender<State>,
    server_id: &'a mut Option<String>,
    bounce: &'a Notify,
    up: bool,
}

type Conn = Framed<Stream, LengthDelimitedCodec>;

struct Welcome {
    framed: Conn,
    server_id: String,
    max_frame_length: u32,
    heartbeat_ms: u32,
}

async fn next_frame(framed: &mut Conn) -> std::result::Result<Frame, String> {
    match framed.next().await {
        Some(Ok(body)) => decode(&body.freeze()).map_err(|e| format!("bad frame from broker: {e}")),
        Some(Err(e)) => Err(format!("read failed: {e}")),
        None => Err("broker closed the connection".into()),
    }
}

/// CHALLENGE, HELLO, WELCOME.
async fn handshake(stream: Stream, proc_key: &str) -> std::result::Result<Welcome, String> {
    let mut framed = Framed::new(stream, codec(DEFAULT_MAX_FRAME_LENGTH));
    match next_frame(&mut framed).await? {
        Frame::Challenge {
            version: PROTOCOL_VERSION,
            ..
        } => {}
        other => return Err(format!("expected CHALLENGE, got {other:?}")),
    }
    let hello = Frame::Hello {
        version: PROTOCOL_VERSION,
        proc_key: proc_key.to_owned(),
        auth: Bytes::new(),
    };
    if let Err(e) = framed.send(encode(&hello)).await {
        return Err(format!("write failed: {e}"));
    }
    match next_frame(&mut framed).await? {
        Frame::Welcome {
            server_id,
            max_frame_length,
            heartbeat_ms,
        } => Ok(Welcome {
            framed,
            server_id,
            max_frame_length,
            heartbeat_ms,
        }),
        // On `proc_key_in_use` we keep our key and retry: the broker drops the old
        // connection within 3 heartbeats, and a new key would orphan every specific
        // channel this process has handed out.
        Frame::Goodbye { reason } => Err(format!("broker refused the connection: {reason}")),
        other => Err(format!("expected WELCOME, got {other:?}")),
    }
}

impl Link<'_> {
    async fn connect_and_run(&mut self) -> String {
        let host = &self.cfg.host;
        let connect = async {
            let stream = (self.dial)()
                .await
                .map_err(|e| format!("can't connect to {host}: {e}"))?;
            handshake(stream, self.proc_key).await
        };
        match timeout(self.cfg.connect_timeout, connect).await {
            Err(_) => format!("timed out connecting to {host}"),
            Ok(Err(reason)) => reason,
            Ok(Ok(welcome)) => self.run(welcome).await,
        }
    }

    async fn run(&mut self, welcome: Welcome) -> String {
        let Welcome {
            mut framed,
            server_id,
            max_frame_length,
            heartbeat_ms,
        } = welcome;
        let max_frame_length = max_frame_length.min(MAX_FRAME_LENGTH_CEILING);
        framed
            .codec_mut()
            .set_max_frame_length(max_frame_length as usize);
        // Never slower than the broker's: it drops a client silent for 3 of its own.
        let heartbeat_ms = self
            .cfg
            .heartbeat_ms
            .map_or(heartbeat_ms, |ms| ms.min(heartbeat_ms));
        let heartbeat = Duration::from_millis(u64::from(heartbeat_ms)).max(MIN_HEARTBEAT);
        let Some(client) = self.client.upgrade() else {
            return "client dropped".into();
        };
        client
            .max_frame_length
            .store(max_frame_length, Ordering::Relaxed);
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

        let (sink, source) = framed.split();
        tokio::select! {
            biased;
            () = self.bounce.notified() => "bounced".into(),
            reason = read_loop(source, heartbeat, self.client) => reason,
            reason = write_loop(sink, self.out_rx, heartbeat, generation) => reason,
        }
    }
}

/// Reads until the link fails. No frame for 3 heartbeats means the broker is gone.
async fn read_loop(
    mut source: SplitStream<Conn>,
    heartbeat: Duration,
    client: &Weak<Client>,
) -> String {
    loop {
        // `timeout` polls the read first: a frame waiting after a stall still counts.
        let body = match timeout(heartbeat * 3, source.next()).await {
            Err(_) => return "broker heartbeat timed out".into(),
            Ok(Some(Ok(body))) => body.freeze(),
            Ok(Some(Err(e))) => return format!("read failed: {e}"),
            Ok(None) => return "broker closed the connection".into(),
        };
        match decode(&body) {
            Ok(Frame::Goodbye { reason }) => return format!("broker said goodbye: {reason}"),
            Ok(frame) => match client.upgrade() {
                Some(c) => c.on_frame(frame),
                None => return "client dropped".into(),
            },
            Err(e) => return format!("bad frame from broker: {e}"),
        }
    }
}

/// Writes queued frames and pings until the link fails. A write that takes longer than
/// 3 heartbeats ends the link.
async fn write_loop(
    mut sink: SplitSink<Conn, Bytes>,
    out_rx: &mut mpsc::Receiver<(u64, Bytes)>,
    heartbeat: Duration,
    generation: u64,
) -> String {
    let mut ping = tokio::time::interval(heartbeat);
    ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut nonce = 0u64;
    let mut batch = Vec::with_capacity(WRITE_BATCH);
    loop {
        tokio::select! {
            biased;
            _ = ping.tick() => {
                nonce += 1;
                batch.push((generation, encode(&Frame::Ping { nonce })));
            }
            n = out_rx.recv_many(&mut batch, WRITE_BATCH) => {
                if n == 0 {
                    return "client dropped".into();
                }
            }
        }
        let write = async {
            for (frame_generation, frame) in batch.drain(..) {
                if frame_generation == generation {
                    sink.feed(frame).await?;
                }
            }
            sink.flush().await
        };
        match timeout(heartbeat * 3, write).await {
            Err(_) => return "write timed out".into(),
            Ok(Err(e)) => return format!("write failed: {e}"),
            Ok(Ok(())) => {}
        }
    }
}
