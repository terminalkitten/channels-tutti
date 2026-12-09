use std::cell::OnceCell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use tokio::sync::mpsc;
use tokio_util::sync::{CancellationToken, WaitForCancellationFuture};
use tutti_protocol::names::split_specific;
use tutti_protocol::{decode, deliver_len, encode, encode_deliver, ErrorCode, Frame};

use crate::persist::{self, Log, Rec, Restored};
use crate::tls::PeerId;

#[derive(Debug, Clone)]
pub struct Limits {
    pub default_capacity: usize,
    /// `(glob, capacity)` overrides; first match wins.
    pub capacities: Vec<(String, usize)>,
    pub group_expiry: Duration,
    pub flush_enabled: bool,
    /// How long a disconnected process's messages are kept (zero: not at all).
    pub grace: Duration,
    pub grace_max_bytes: usize,
    pub max_members_per_group: usize,
    /// Memberships one process may have added (that still exist), across reconnects.
    pub max_groups_per_conn: usize,
    /// Bytes buffered across all queues and grace buffers, with per-message overhead.
    pub max_queued_bytes: usize,
    /// Largest frame the codec writes; DELIVERs are split to fit.
    pub max_frame_length: usize,
    /// RECVs one connection may have waiting.
    pub max_recv_waiters: usize,
    /// Longest TTL a message may ask for.
    pub max_ttl: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            default_capacity: 100,
            capacities: vec![],
            group_expiry: Duration::from_secs(86400),
            flush_enabled: true,
            grace: Duration::from_secs(5),
            grace_max_bytes: 16 << 20,
            max_members_per_group: 100_000,
            max_groups_per_conn: 100_000,
            max_queued_bytes: 512 << 20,
            max_frame_length: tutti_protocol::DEFAULT_MAX_FRAME_LENGTH as usize,
            max_recv_waiters: 10_000,
            max_ttl: Duration::from_secs(86400),
        }
    }
}

impl Limits {
    /// Capacity of a normal channel, like channels_redis' `get_capacity`.
    pub fn capacity(&self, channel: &str) -> usize {
        self.capacities
            .iter()
            .find(|(glob, _)| glob_match(glob.as_bytes(), channel.as_bytes()))
            .map_or(self.default_capacity, |(_, n)| *n)
    }
}

/// fnmatch-style glob: `*`, `?`, `[seq]` and `[!seq]` (no ranges), as channels_redis
/// compiles `channel_capacity` keys with `fnmatch.translate`.
fn glob_match(pattern: &[u8], name: &[u8]) -> bool {
    let (mut p, mut n) = (0, 0);
    let mut star: Option<(usize, usize)> = None;
    while n < name.len() {
        let step = match pattern.get(p) {
            Some(b'*') => {
                star = Some((p, n));
                p += 1;
                continue;
            }
            Some(b'?') => Some(1),
            Some(b'[') => class_match(&pattern[p..], name[n]),
            Some(c) if *c == name[n] => Some(1),
            _ => None,
        };
        match (step, star) {
            (Some(len), _) => {
                p += len;
                n += 1;
            }
            (None, Some((sp, sn))) => {
                p = sp + 1;
                n = sn + 1;
                star = Some((sp, sn + 1));
            }
            (None, None) => return false,
        }
    }
    pattern[p..].iter().all(|c| *c == b'*')
}

/// Matches `[seq]` / `[!seq]` at the start of `pattern` against `c`. Returns the class's
/// length in the pattern on a match. An unclosed `[` is a literal, as in fnmatch.
fn class_match(pattern: &[u8], c: u8) -> Option<usize> {
    let negate = pattern.get(1) == Some(&b'!');
    let start = 1 + usize::from(negate);
    // A `]` right after `[` or `[!` is a member, not the end.
    let Some(end) = pattern
        .iter()
        .skip(start + 1)
        .position(|b| *b == b']')
        .map(|i| i + start + 1)
    else {
        return (c == b'[').then_some(1);
    };
    (pattern[start..end].contains(&c) != negate).then_some(end + 1)
}

/// A frame on a connection's outbound queue. DELIVERs carry their expiry, so unsent
/// ones keep it in the grace buffer.
#[derive(Debug, Clone)]
pub struct Out {
    pub frame: Bytes,
    pub expires: Option<Instant>,
}

impl From<Bytes> for Out {
    fn from(frame: Bytes) -> Self {
        Self {
            frame,
            expires: None,
        }
    }
}

pub struct Conn {
    pub id: u64,
    pub proc_key: String,
    /// The client certificate's identity, with mTLS.
    peer: Option<PeerId>,
    tx: mpsc::Sender<Out>,
    recv_waits: Mutex<HashMap<u32, String>>,
    closed: CancellationToken,
}

impl Conn {
    /// Queues a frame without waiting. False if the outbound queue is full or closed;
    /// `frame` only runs (encodes) once a slot is reserved, so drops cost no encoding.
    pub fn push(&self, frame: impl FnOnce() -> Bytes) -> bool {
        self.push_expiring(frame, None)
    }

    fn push_expiring(&self, frame: impl FnOnce() -> Bytes, expires: Option<Instant>) -> bool {
        match self.tx.try_reserve() {
            Ok(permit) => {
                permit.send(Out {
                    frame: frame(),
                    expires,
                });
                true
            }
            Err(_) => false,
        }
    }

    /// Queues an encoded frame if there's room.
    pub fn try_send(&self, frame: Bytes) -> Result<(), mpsc::error::TrySendError<Out>> {
        self.tx.try_send(frame.into())
    }

    /// Queues an encoded frame, waiting for room. False if the writer is gone.
    pub async fn send(&self, frame: Bytes) -> bool {
        self.tx.send(frame.into()).await.is_ok()
    }

    /// Asks the connection to close, e.g. when it lost a reply it can only get back by
    /// reconnecting.
    pub fn close(&self) {
        self.closed.cancel();
    }

    pub fn closed(&self) -> WaitForCancellationFuture<'_> {
        self.closed.cancelled()
    }

    fn waits(&self) -> MutexGuard<'_, HashMap<u32, String>> {
        self.recv_waits
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

struct Waiter {
    conn: Arc<Conn>,
    req_id: u32,
}

/// What a queued message counts against `max_queued_bytes`: its payload, the name it's
/// queued under, and a fixed overhead, so empty messages aren't free.
fn cost(name_len: usize, payload_len: usize) -> usize {
    const OVERHEAD: usize = 64;
    payload_len + name_len + OVERHEAD
}

fn ids_len<S: AsRef<str>>(local_ids: &[S]) -> usize {
    local_ids.iter().map(|id| id.as_ref().len()).sum()
}

struct Channel {
    capacity: usize,
    /// `(expires, seq, payload)`; the seq is 0 without `--persist`.
    items: VecDeque<(Instant, u64, Bytes)>,
    waiters: VecDeque<Waiter>,
}

impl Channel {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            items: VecDeque::new(),
            waiters: VecDeque::new(),
        }
    }

    fn is_idle(&self) -> bool {
        self.items.is_empty() && self.waiters.is_empty()
    }

    fn charged(&self, name_len: usize) -> usize {
        self.items
            .iter()
            .map(|(_, _, p)| cost(name_len, p.len()))
            .sum()
    }

    fn pop_live(
        &mut self,
        name_len: usize,
        now: Instant,
        expired: &AtomicU64,
    ) -> (Option<(u64, Bytes)>, usize) {
        let mut freed = 0;
        while let Some((expires, seq, payload)) = self.items.pop_front() {
            freed += cost(name_len, payload.len());
            if expires > now {
                return (Some((seq, payload)), freed);
            }
            crate::metrics::inc(expired);
        }
        (None, freed)
    }

    fn drop_expired(&mut self, name_len: usize, now: Instant, expired: &AtomicU64) -> usize {
        let mut freed = 0;
        self.items.retain(|(expires, _, payload)| {
            let keep = *expires > now;
            if !keep {
                freed += cost(name_len, payload.len());
                crate::metrics::inc(expired);
            }
            keep
        });
        freed
    }
}

/// A payload sliced from a connection's read buffer. Queued messages get their own copy:
/// keeping the slice would pin the whole buffer in memory.
struct Payload<'a> {
    body: &'a Bytes,
    /// One copy for every queue, for a GROUP_SEND.
    shared: Option<OnceCell<Bytes>>,
}

impl<'a> Payload<'a> {
    fn new(body: &'a Bytes) -> Self {
        Self { body, shared: None }
    }

    fn shared(body: &'a Bytes) -> Self {
        Self {
            body,
            shared: Some(OnceCell::new()),
        }
    }

    fn owned(&self) -> Bytes {
        let copy = || Bytes::copy_from_slice(self.body);
        match &self.shared {
            Some(cell) => cell.get_or_init(copy).clone(),
            None => copy(),
        }
    }
}

#[derive(Default)]
struct Group {
    members: HashMap<Arc<str>, Instant>,
    /// What GROUP_SEND fans out to, rebuilt after members join or leave.
    fan_out: Option<Arc<FanOut>>,
}

/// A group's members, split into local ids by process and normal channels.
struct FanOut {
    by_proc: Vec<(String, Vec<LocalId>)>,
    normal: Vec<Arc<str>>,
    /// The first member expiry, when this goes stale.
    until: Option<Instant>,
}

/// A member's local id: the tail of its channel name.
struct LocalId {
    channel: Arc<str>,
    at: usize,
}

impl AsRef<str> for LocalId {
    fn as_ref(&self) -> &str {
        &self.channel[self.at..]
    }
}

impl FanOut {
    fn is_fresh(&self, now: Instant) -> bool {
        self.until.is_none_or(|until| until > now)
    }

    fn add(&mut self, channel: Arc<str>) {
        let Some((proc_key, local_id)) = split_specific(&channel) else {
            return self.normal.push(channel);
        };
        let at = channel.len() - local_id.len();
        let id = LocalId {
            channel: channel.clone(),
            at,
        };
        match self.by_proc.iter_mut().find(|(p, _)| p == proc_key) {
            Some((_, ids)) => ids.push(id),
            None => self.by_proc.push((proc_key.to_owned(), vec![id])),
        }
    }

    /// False if `channel` isn't in the snapshot.
    fn remove(&mut self, channel: &str) -> bool {
        let Some((proc_key, _)) = split_specific(channel) else {
            let Some(i) = self.normal.iter().position(|c| &**c == channel) else {
                return false;
            };
            self.normal.swap_remove(i);
            return true;
        };
        let Some(p) = self.by_proc.iter().position(|(p, _)| p == proc_key) else {
            return false;
        };
        let ids = &mut self.by_proc[p].1;
        let Some(i) = ids.iter().position(|id| &*id.channel == channel) else {
            return false;
        };
        ids.swap_remove(i);
        if ids.is_empty() {
            self.by_proc.swap_remove(p);
        }
        true
    }
}

impl Group {
    fn insert(&mut self, channel: &str, expires: Instant) {
        if let Some(e) = self.members.get_mut(channel) {
            *e = expires;
            return;
        }
        let channel: Arc<str> = channel.into();
        self.members.insert(channel.clone(), expires);
        // Patch the snapshot in place unless a GROUP_SEND still holds it.
        if let Some(f) = self.fan_out.as_mut().and_then(Arc::get_mut) {
            f.until = Some(f.until.map_or(expires, |u| u.min(expires)));
            f.add(channel);
        } else {
            self.fan_out = None;
        }
    }

    fn remove(&mut self, channel: &str) {
        if self.members.remove(channel).is_none() {
            return;
        }
        if !self
            .fan_out
            .as_mut()
            .and_then(Arc::get_mut)
            .is_some_and(|f| f.remove(channel))
        {
            self.fan_out = None;
        }
    }

    fn drop_expired(&mut self, now: Instant) {
        let before = self.members.len();
        self.members.retain(|_, expires| *expires > now);
        if self.members.len() != before {
            self.fan_out = None;
        }
    }

    fn fresh_fan_out(&self, now: Instant) -> Option<Arc<FanOut>> {
        self.fan_out.clone().filter(|f| f.is_fresh(now))
    }

    fn fan_out(&mut self, now: Instant) -> Arc<FanOut> {
        if let Some(f) = self.fresh_fan_out(now) {
            return f;
        }
        self.drop_expired(now);
        let mut by_proc: HashMap<&str, Vec<LocalId>> = HashMap::new();
        let mut normal = Vec::new();
        for channel in self.members.keys() {
            match split_specific(channel) {
                Some((proc_key, local_id)) => by_proc.entry(proc_key).or_default().push(LocalId {
                    channel: channel.clone(),
                    at: channel.len() - local_id.len(),
                }),
                None => normal.push(channel.clone()),
            }
        }
        let f = Arc::new(FanOut {
            by_proc: by_proc
                .into_iter()
                .map(|(proc_key, ids)| (proc_key.to_owned(), ids))
                .collect(),
            normal,
            until: self.members.values().min().copied(),
        });
        self.fan_out = Some(f.clone());
        f
    }
}

mod procs {
    use super::*;

    /// Connected processes by key. Lock order is a grace shard, then a procs shard:
    /// the only way to hold a procs guard is through [`Procs::lock`], which locks the
    /// grace entry first.
    pub(super) struct Procs(DashMap<String, Arc<Conn>>);

    impl Procs {
        pub fn new() -> Self {
            Self(DashMap::new())
        }

        pub fn get(&self, key: &str) -> Option<Arc<Conn>> {
            self.0.get(key).map(|c| c.clone())
        }

        pub fn lock<'a>(
            &'a self,
            grace: &'a DashMap<String, Grace>,
            key: String,
        ) -> (Entry<'a, String, Grace>, Entry<'a, String, Arc<Conn>>) {
            let grace = grace.entry(key.clone());
            (grace, self.0.entry(key))
        }

        #[cfg(test)]
        pub fn len(&self) -> usize {
            self.0.len()
        }
    }
}

/// A DELIVER kept for a process while it's away.
pub struct KeptDeliver {
    /// 0 without `--persist`.
    pub seq: u64,
    pub expires: Instant,
    pub local_ids: Vec<String>,
    pub payload: Bytes,
}

/// DELIVERs kept for a process, oldest first.
pub type Kept = Vec<KeptDeliver>;

struct Grace {
    until: Instant,
    /// Who held the key: only they may take the buffer back.
    peer: Option<PeerId>,
    items: VecDeque<KeptDeliver>,
    /// Payload bytes, for `grace_max_bytes`.
    bytes: usize,
    /// What the items count against `max_queued_bytes`.
    charged: usize,
}

/// Gauges for the metrics endpoint.
pub struct Sizes {
    pub channels: usize,
    pub groups: usize,
    pub queued_bytes: usize,
}

pub struct State {
    limits: Limits,
    next_conn_id: AtomicU64,
    procs: procs::Procs,
    channels: DashMap<String, Channel>,
    groups: DashMap<String, Group>,
    grace: DashMap<String, Grace>,
    /// `(group, channel)` memberships added by each process key.
    added: DashMap<String, HashSet<(String, String)>>,
    queued_bytes: AtomicUsize,
    pub metrics: crate::metrics::Metrics,
    log: Option<Log>,
}

impl State {
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            next_conn_id: AtomicU64::new(1),
            procs: procs::Procs::new(),
            channels: DashMap::new(),
            groups: DashMap::new(),
            grace: DashMap::new(),
            added: DashMap::new(),
            queued_bytes: AtomicUsize::new(0),
            metrics: crate::metrics::Metrics::default(),
            log: None,
        }
    }

    /// A state persisted in `dir` (`--persist`), holding what was there.
    pub fn open(
        limits: Limits,
        dir: &std::path::Path,
        fsync: crate::Fsync,
        max_pending: usize,
    ) -> std::io::Result<Self> {
        let (log, restored) = Log::open(dir, fsync, max_pending)?;
        tracing::info!(
            dir = %dir.display(),
            messages = restored.items.len(),
            memberships = restored.members.len(),
            grace_buffers = restored.grace.len(),
            "persist: restored"
        );
        let state = Self {
            log: Some(log),
            ..Self::new(limits)
        };
        state.restore(restored);
        Ok(state)
    }

    fn restore(&self, restored: Restored) {
        let Some(log) = &self.log else { return };
        let (now, now_ms) = (Instant::now(), persist::unix_ms_now());
        let mut dropped = 0;
        for (seq, (channel, expires, payload)) in restored.items {
            let Some(expires) = persist::deadline(expires, now_ms, now) else {
                continue;
            };
            let mut ch = self.channel(&channel);
            let name_len = ch.key().len();
            // Limits may be lower than when these were queued: the oldest go first.
            if ch.capacity > 0 && ch.items.len() >= ch.capacity {
                if let Some((_, old, p)) = ch.items.pop_front() {
                    self.release(cost(name_len, p.len()));
                    log.pop(old);
                    dropped += 1;
                }
            }
            if ch.capacity == 0 || !self.reserve(cost(name_len, payload.len())) {
                log.pop(seq);
                dropped += 1;
                continue;
            }
            ch.items.push_back((expires, seq, payload));
        }
        self.channels.retain(|_, ch| !ch.is_idle());
        for ((group, channel), expires) in restored.members {
            if let Some(expires) = persist::deadline(expires, now_ms, now) {
                self.groups
                    .entry(group.into())
                    .or_default()
                    .insert(&channel, expires);
            }
        }
        for (key, (peer, items)) in restored.grace {
            dropped += self.restore_grace(log, key, &peer, items, now, now_ms);
        }
        if dropped > 0 {
            tracing::warn!(
                dropped,
                "persist: restored messages over the current limits were dropped"
            );
        }
    }

    /// Reopens a grace buffer for a full grace window: the broker's downtime doesn't
    /// count. Returns how many items were dropped.
    fn restore_grace(
        &self,
        log: &Log,
        key: Box<str>,
        peer: &[u8],
        items: VecDeque<persist::GraceItem>,
        now: Instant,
        now_ms: u64,
    ) -> usize {
        let total = items.len();
        let mut grace = Grace {
            until: now + self.limits.grace,
            peer: (!peer.is_empty()).then(|| PeerId::from_bytes(peer)),
            items: VecDeque::new(),
            bytes: 0,
            charged: 0,
        };
        let mut full = self.limits.grace.is_zero();
        // Newest first: at the byte cap, the oldest are the ones to drop.
        for item in items.into_iter().rev() {
            let len = item.payload.len();
            let local_ids: Vec<String> = item.local_ids.iter().map(|id| id.to_string()).collect();
            let charge = cost(ids_len(&local_ids), len);
            let expires = persist::deadline(item.expires, now_ms, now);
            full = full
                || grace.bytes + len > self.limits.grace_max_bytes
                || expires.is_some_and(|_| !self.reserve(charge));
            let Some(expires) = expires.filter(|_| !full) else {
                log.pop(item.seq);
                continue;
            };
            grace.bytes += len;
            grace.charged += charge;
            grace.items.push_front(KeptDeliver {
                seq: item.seq,
                expires,
                local_ids,
                payload: item.payload,
            });
        }
        let dropped = total - grace.items.len();
        if !grace.items.is_empty() {
            self.grace.insert(key.into(), grace);
        }
        dropped
    }

    /// Log statistics, with `--persist`.
    pub fn persist_stats(&self) -> Option<&persist::Stats> {
        self.log.as_ref().map(|log| &*log.stats)
    }

    /// True when the log should be compacted: then run [`State::checkpoint`].
    pub fn checkpoint_due(&self) -> bool {
        self.log
            .as_ref()
            .is_some_and(|log| log.checkpoint_due(self.queued_bytes.load(Ordering::Relaxed)))
    }

    /// Snapshots the queues and groups, replacing the log so far. Blocks.
    pub fn checkpoint(&self) {
        let Some(log) = &self.log else { return };
        if let Err(e) = log.checkpoint(|| self.snapshot(log)) {
            tracing::error!(error = %e, "persist: snapshot failed");
        }
    }

    fn snapshot(&self, log: &Log) -> Vec<Rec> {
        let mut recs = Vec::new();
        for ch in &self.channels {
            for (expires, seq, payload) in &ch.items {
                recs.push(Rec::Enq {
                    seq: *seq,
                    expires: log.unix_ms(*expires),
                    channel: ch.key().as_str().into(),
                    payload: payload.clone(),
                });
            }
        }
        for g in &self.groups {
            for (channel, expires) in &g.members {
                recs.push(Rec::GroupSet {
                    expires: log.unix_ms(*expires),
                    group: g.key().as_str().into(),
                    channel: (**channel).into(),
                });
            }
        }
        for g in &self.grace {
            let peer = g.peer.as_ref().map_or(&[][..], PeerId::as_bytes);
            for d in &g.items {
                recs.push(Rec::GraceAdd {
                    front: false,
                    key: g.key().as_str().into(),
                    peer: Bytes::copy_from_slice(peer),
                    item: persist::GraceItem {
                        seq: d.seq,
                        expires: log.unix_ms(d.expires),
                        local_ids: d.local_ids.iter().map(|id| id.as_str().into()).collect(),
                        payload: d.payload.clone(),
                    },
                });
            }
        }
        recs
    }

    /// Writes and fsyncs the log, with `--persist`. Changes after this aren't logged.
    pub fn close_log(&self) {
        if let Some(log) = &self.log {
            log.close();
        }
    }

    /// Registers a process. `None` if its key is already connected, or is in its grace
    /// window after a connection with another `peer`. Also returns the DELIVERs kept for
    /// it while it was away, oldest first: the connection writes them ahead of anything
    /// sent from now on.
    pub fn register(
        &self,
        proc_key: String,
        peer: Option<PeerId>,
        tx: mpsc::Sender<Out>,
    ) -> Option<(Arc<Conn>, Kept)> {
        let (grace, procs) = self.procs.lock(&self.grace, proc_key);
        let Entry::Vacant(slot) = procs else {
            return None;
        };
        let now = Instant::now();
        if matches!(&grace, Entry::Occupied(g) if g.get().until > now && g.get().peer != peer) {
            return None;
        }
        let conn = Arc::new(Conn {
            id: self.next_conn_id.fetch_add(1, Ordering::Relaxed),
            proc_key: slot.key().clone(),
            peer,
            tx,
            recv_waits: Mutex::new(HashMap::new()),
            closed: CancellationToken::new(),
        });
        let mut kept = Kept::new();
        if let Entry::Occupied(grace) = grace {
            let grace = grace.remove();
            self.release(grace.charged);
            let total = grace.items.len();
            let live = grace.until > now;
            for d in grace.items {
                if let Some(log) = &self.log {
                    log.pop(d.seq);
                }
                if live && d.expires > now {
                    kept.push(d);
                }
            }
            self.drop_grace(total - kept.len());
        }
        slot.insert(conn.clone());
        Some((conn, kept))
    }

    /// Forgets a connection and its waiters, and opens its grace buffer. Group
    /// memberships stay until they expire, so a process reconnecting with the same key
    /// keeps its groups.
    pub fn on_disconnect(&self, conn: &Conn) {
        let (grace, procs) = self.procs.lock(&self.grace, conn.proc_key.clone());
        let removed = match procs {
            Entry::Occupied(c) if c.get().id == conn.id => {
                c.remove();
                true
            }
            other => {
                drop(other);
                false
            }
        };
        tracing::debug!(proc_key = conn.proc_key, removed, "on_disconnect");
        if removed && !self.limits.grace.is_zero() {
            grace.or_insert(Grace {
                until: Instant::now() + self.limits.grace,
                peer: conn.peer.clone(),
                items: VecDeque::new(),
                bytes: 0,
                charged: 0,
            });
        } else {
            drop(grace);
        }
        let waits = std::mem::take(&mut *conn.waits());
        for (req_id, channel) in waits {
            self.drop_waiter(&channel, conn.id, req_id);
        }
    }

    fn drop_waiter(&self, channel: &str, conn_id: u64, req_id: u32) {
        if let Some(mut ch) = self.channels.get_mut(channel) {
            ch.waiters
                .retain(|w| !(w.conn.id == conn_id && w.req_id == req_id));
        }
        self.channels.remove_if(channel, |_, ch| ch.is_idle());
    }

    /// SEND. The caller has validated the channel name.
    pub fn send(&self, channel: String, ttl: Duration, payload: &Bytes) -> Result<(), ErrorCode> {
        let payload = Payload::new(payload);
        match split_specific(&channel) {
            Some((proc_key, local_id)) => {
                self.deliver(proc_key, &[local_id], self.deadline(ttl), &payload);
                Ok(())
            }
            // The deadline only when it's queued: a waiter takes it now.
            None => self.send_normal(&channel, Instant::now(), || self.deadline(ttl), &payload),
        }
    }

    fn deadline(&self, ttl: Duration) -> Instant {
        tutti_protocol::expiry_deadline(ttl.min(self.limits.max_ttl))
    }

    /// The channel's queue, created if it's new.
    fn channel(&self, name: &str) -> dashmap::mapref::one::RefMut<'_, String, Channel> {
        match self.channels.get_mut(name) {
            Some(ch) => ch,
            None => self
                .channels
                .entry(name.to_owned())
                .or_insert_with(|| Channel::new(self.limits.capacity(name))),
        }
    }

    fn send_normal(
        &self,
        channel: &str,
        now: Instant,
        expires: impl FnOnce() -> Instant,
        payload: &Payload<'_>,
    ) -> Result<(), ErrorCode> {
        let mut ch = self.channel(channel);
        while let Some(waiter) = ch.waiters.pop_front() {
            {
                let mut waits = waiter.conn.waits();
                if waits.get(&waiter.req_id) != Some(ch.key()) {
                    continue;
                }
                waits.remove(&waiter.req_id);
            }
            let frame = || {
                encode(&Frame::RecvResult {
                    req_id: waiter.req_id,
                    payload: payload.body.clone(),
                })
            };
            if waiter.conn.push(frame) {
                return Ok(());
            }
            // Its RECV would hang unanswered: close it so the client retries.
            waiter.conn.close();
            self.metrics
                .dropped_slow_consumer
                .fetch_add(1, Ordering::Relaxed);
        }
        let capacity = ch.capacity;
        if ch.items.len() >= capacity {
            let name_len = ch.key().len();
            let freed = ch.drop_expired(name_len, now, &self.metrics.dropped_expired);
            self.release(freed);
            if ch.items.len() >= capacity {
                crate::metrics::inc(&self.metrics.dropped_capacity);
                return Err(ErrorCode::ChannelFull);
            }
        }
        let charge = cost(ch.key().len(), payload.body.len());
        if !self.reserve(charge) {
            return Err(ErrorCode::LimitExceeded);
        }
        let (expires, payload) = (expires(), payload.owned());
        let seq = match &self.log {
            None => 0,
            Some(log) => match log.enq(ch.key(), expires, &payload) {
                Some(seq) => seq,
                None => {
                    self.release(charge);
                    return Err(ErrorCode::LimitExceeded);
                }
            },
        };
        ch.items.push_back((expires, seq, payload));
        Ok(())
    }

    /// RECV on a normal channel: a message now, or `None` after registering a waiter.
    /// `BadFrame` if `req_id` is already waiting.
    pub fn recv(
        &self,
        conn: &Arc<Conn>,
        req_id: u32,
        channel: String,
    ) -> Result<Option<Bytes>, ErrorCode> {
        {
            let waits = conn.waits();
            if waits.contains_key(&req_id) {
                return Err(ErrorCode::BadFrame);
            }
            if waits.len() >= self.limits.max_recv_waiters {
                return Err(ErrorCode::LimitExceeded);
            }
        }
        let mut ch = self.channel(&channel);
        let name_len = ch.key().len();
        let (payload, freed) = ch.pop_live(name_len, Instant::now(), &self.metrics.dropped_expired);
        self.release(freed);
        if let Some((seq, payload)) = payload {
            if let Some(log) = &self.log {
                log.pop(seq);
            }
            return Ok(Some(payload));
        }
        conn.waits().insert(req_id, channel);
        ch.waiters.push_back(Waiter {
            conn: conn.clone(),
            req_id,
        });
        Ok(None)
    }

    pub fn recv_cancel(&self, conn: &Conn, req_id: u32) {
        let channel = conn.waits().remove(&req_id);
        if let Some(channel) = channel {
            self.drop_waiter(&channel, conn.id, req_id);
        }
    }

    /// GROUP_ADD from `conn`. `LimitExceeded` if the group is full, or its process has added
    /// `max_groups_per_conn` memberships that still exist.
    pub fn group_add(&self, conn: &Conn, group: &str, channel: &str) -> Result<(), ErrorCode> {
        let key = (group.to_owned(), channel.to_owned());
        let max = self.limits.max_groups_per_conn;
        // Lock order: an `added` shard, then a `groups` shard.
        if let Some(mut added) = self.added.get_mut(&conn.proc_key) {
            if !added.contains(&key) && added.len() >= max {
                added.retain(|(g, c)| self.is_member(g, c));
                if added.len() >= max {
                    return Err(ErrorCode::LimitExceeded);
                }
            }
        }
        let now = Instant::now();
        let mut g = self.groups.entry(key.0.clone()).or_default();
        if !g.members.contains_key(channel) && g.members.len() >= self.limits.max_members_per_group
        {
            g.drop_expired(now);
            if g.members.len() >= self.limits.max_members_per_group {
                return Err(ErrorCode::LimitExceeded);
            }
        }
        let expires = tutti_protocol::expiry_deadline(self.limits.group_expiry);
        g.insert(channel, expires);
        if let Some(log) = &self.log {
            log.group_set(group, channel, expires);
        }
        drop(g);
        self.added
            .entry(conn.proc_key.clone())
            .or_default()
            .insert(key);
        Ok(())
    }

    pub fn group_discard(&self, conn: &Conn, group: &str, channel: &str) {
        if let Some(mut added) = self.added.get_mut(&conn.proc_key) {
            added.remove(&(group.to_owned(), channel.to_owned()));
        }
        self.added
            .remove_if(&conn.proc_key, |_, added| added.is_empty());
        if let Some(mut g) = self.groups.get_mut(group) {
            g.remove(channel);
            if let Some(log) = &self.log {
                log.group_del(group, channel);
            }
        }
        self.groups.remove_if(group, |_, g| g.members.is_empty());
    }

    /// GROUP_SEND: one DELIVER per connected process, normal members enqueued as SEND.
    /// Fans out from a snapshot of the members, outside the group's lock.
    pub fn group_send(&self, group: &str, ttl: Duration, payload: &Bytes) {
        let now = Instant::now();
        let Some(fresh) = self.groups.get(group).map(|g| g.fresh_fan_out(now)) else {
            return;
        };
        let fan_out = match fresh {
            Some(f) => f,
            None => match self.groups.get_mut(group) {
                Some(mut g) => g.fan_out(now),
                None => return,
            },
        };
        let expires = self.deadline(ttl);
        let payload = Payload::shared(payload);
        for (proc_key, local_ids) in &fan_out.by_proc {
            self.deliver(proc_key, local_ids, expires, &payload);
        }
        for channel in &fan_out.normal {
            // channels_redis ignores full channels in group_send too.
            let _ = self.send_normal(channel, now, || expires, &payload);
        }
    }

    fn is_member(&self, group: &str, channel: &str) -> bool {
        self.groups
            .get(group)
            .is_some_and(|g| g.members.contains_key(channel))
    }

    fn deliver<S: AsRef<str>>(
        &self,
        proc_key: &str,
        local_ids: &[S],
        expires: Instant,
        payload: &Payload<'_>,
    ) {
        if let Some(conn) = self.procs.get(proc_key) {
            return self.push_deliver(&conn, local_ids, payload.body, expires);
        }
        let Some(mut grace) = self.grace.get_mut(proc_key) else {
            if let Some(conn) = self.procs.get(proc_key) {
                self.push_deliver(&conn, local_ids, payload.body, expires);
            } else {
                tracing::debug!(proc_key, "dropped DELIVER: process away, no grace buffer");
                self.drop_grace(1);
            }
            return;
        };
        let now = Instant::now();
        let max = self.limits.grace_max_bytes;
        let len = payload.body.len();
        if grace.until <= now || len > max {
            tracing::debug!(proc_key, "dropped DELIVER: grace over or payload too big");
            self.drop_grace(1);
            return;
        }
        while grace.bytes + len > max {
            let Some(old) = grace.items.pop_front() else {
                break;
            };
            let freed = cost(ids_len(&old.local_ids), old.payload.len());
            grace.bytes -= old.payload.len();
            grace.charged -= freed;
            self.release(freed);
            self.drop_grace(1);
            if let Some(log) = &self.log {
                log.pop(old.seq);
            }
        }
        let charge = cost(ids_len(local_ids), len);
        if !self.reserve(charge) {
            self.drop_grace(1);
            return;
        }
        grace.bytes += len;
        grace.charged += charge;
        let payload = payload.owned();
        let seq = self.log.as_ref().map_or(0, |log| {
            let peer = grace.peer.as_ref().map_or(&[][..], PeerId::as_bytes);
            log.grace_add(false, proc_key, peer, expires, local_ids, &payload)
        });
        let local_ids = local_ids.iter().map(|id| id.as_ref().to_owned()).collect();
        grace.items.push_back(KeptDeliver {
            seq,
            expires,
            local_ids,
            payload,
        });
    }

    /// DELIVERs a dead connection never wrote, oldest first: back into its grace buffer,
    /// ahead of anything newer, with their own expiry. Other frames (replies) die with
    /// the connection.
    pub fn keep_unsent(&self, proc_key: &str, frames: &[Out]) {
        let now = Instant::now();
        let delivers: Vec<_> = frames
            .iter()
            .filter_map(|out| match decode(&out.frame) {
                Ok(Frame::Deliver { local_ids, payload }) => Some(KeptDeliver {
                    seq: 0,
                    expires: out.expires.unwrap_or(now),
                    local_ids,
                    payload,
                }),
                _ => None,
            })
            .collect();
        tracing::debug!(
            proc_key,
            frames = frames.len(),
            delivers = delivers.len(),
            "unsent"
        );
        if delivers.is_empty() {
            return;
        }
        let total = delivers.len();
        let Entry::Occupied(mut grace) = self.grace.entry(proc_key.to_owned()) else {
            // No buffer (grace off, or the process already came back and took
            // it): hand them to the new connection, behind what it already got.
            match self.procs.get(proc_key) {
                Some(conn) => {
                    for d in delivers {
                        self.push_deliver(&conn, &d.local_ids, &d.payload, d.expires);
                    }
                }
                None => self.drop_grace(total),
            }
            return;
        };
        let grace = grace.get_mut();
        let until = grace.until;
        let mut kept = 0;
        for d in delivers.into_iter().rev() {
            if d.expires.min(until) <= now {
                continue;
            }
            // These are the oldest: at the byte cap, they're the ones to drop.
            let len = d.payload.len();
            let charge = cost(ids_len(&d.local_ids), len);
            if grace.bytes + len > self.limits.grace_max_bytes || !self.reserve(charge) {
                break;
            }
            grace.bytes += len;
            grace.charged += charge;
            // A copy, so the item doesn't pin the whole frame it was decoded from.
            let payload = Bytes::copy_from_slice(&d.payload);
            let seq = self.log.as_ref().map_or(0, |log| {
                let peer = grace.peer.as_ref().map_or(&[][..], PeerId::as_bytes);
                log.grace_add(true, proc_key, peer, d.expires, &d.local_ids, &payload)
            });
            grace.items.push_front(KeptDeliver {
                seq,
                expires: d.expires,
                local_ids: d.local_ids,
                payload,
            });
            kept += 1;
        }
        self.drop_grace(total - kept);
    }

    fn drop_grace(&self, n: usize) {
        self.metrics
            .dropped_grace
            .fetch_add(n as u64, Ordering::Relaxed);
    }

    fn push_deliver<S: AsRef<str>>(
        &self,
        conn: &Conn,
        local_ids: &[S],
        payload: &[u8],
        expires: Instant,
    ) {
        let proc_key = conn.proc_key.as_str();
        self.deliver_chunks(local_ids, payload.len(), |ids| {
            if conn.push_expiring(|| encode_deliver(ids, payload), Some(expires)) {
                return;
            }
            if let Some(total) = crate::metrics::inc_sampled(&self.metrics.dropped_slow_consumer) {
                tracing::warn!(
                    proc_key,
                    dropped_total = total,
                    "slow consumer: dropped DELIVER"
                );
            }
        });
    }

    /// The DELIVERs for `kept`, split to fit `max_frame_length`.
    pub fn encode_kept(&self, kept: &Kept) -> Vec<Out> {
        let mut out = Vec::with_capacity(kept.len());
        for d in kept {
            self.deliver_chunks(&d.local_ids, d.payload.len(), |ids| {
                out.push(Out {
                    frame: encode_deliver(ids, &d.payload),
                    expires: Some(d.expires),
                });
            });
        }
        out
    }

    /// Calls `each` with runs of `local_ids` whose DELIVER fits `max_frame_length`. Ids
    /// that don't fit even alone are dropped.
    fn deliver_chunks<S: AsRef<str>>(
        &self,
        local_ids: &[S],
        payload_len: usize,
        mut each: impl FnMut(&[S]),
    ) {
        let max = self.limits.max_frame_length;
        if deliver_len(local_ids, payload_len) <= max {
            return each(local_ids);
        }
        let none: &[&str] = &[];
        // The ids array's header grows by at most 4 bytes.
        let empty = deliver_len(none, payload_len) + 4;
        let (mut start, mut size) = (0, empty);
        for (i, id) in local_ids.iter().enumerate() {
            if deliver_len(&[id.as_ref()], payload_len) > max {
                crate::metrics::inc(&self.metrics.dropped_too_large);
                if start < i {
                    each(&local_ids[start..i]);
                }
                (start, size) = (i + 1, empty);
                continue;
            }
            let cost = deliver_len(&[id.as_ref()], 0) - deliver_len(none, 0);
            if size + cost > max && start < i {
                each(&local_ids[start..i]);
                (start, size) = (i, empty);
            }
            size += cost;
        }
        if start < local_ids.len() {
            each(&local_ids[start..]);
        }
    }

    /// FLUSH: clears queues and groups. Waiters get ERR internal "flushed".
    pub fn flush(&self) -> Result<(), ErrorCode> {
        if !self.limits.flush_enabled {
            return Err(ErrorCode::NotSupported);
        }
        self.groups.clear();
        self.added.clear();
        self.grace.retain(|_, g| {
            g.items.clear();
            g.bytes = 0;
            self.release(std::mem::take(&mut g.charged));
            true
        });
        self.channels.retain(|name, ch| {
            for w in ch.waiters.drain(..) {
                if w.conn.waits().remove(&w.req_id).is_some() {
                    let message = "flushed".to_owned();
                    let pushed = w.conn.push(|| {
                        encode(&Frame::Err {
                            req_id: w.req_id,
                            code: ErrorCode::Internal,
                            message,
                        })
                    });
                    if !pushed {
                        w.conn.close();
                    }
                }
            }
            self.release(ch.charged(name.len()));
            false
        });
        if let Some(log) = &self.log {
            log.flush();
        }
        Ok(())
    }

    /// Drops expired messages and memberships, and empty queues and groups. Walks every
    /// entry, each tick.
    pub fn sweep(&self) {
        self.sweep_at(Instant::now());
    }

    fn sweep_at(&self, now: Instant) {
        self.channels.retain(|name, ch| {
            self.release(ch.drop_expired(name.len(), now, &self.metrics.dropped_expired));
            !ch.is_idle()
        });
        self.groups.retain(|_, g| {
            g.drop_expired(now);
            !g.members.is_empty()
        });
        self.added.retain(|_, added| {
            added.retain(|(g, c)| self.is_member(g, c));
            !added.is_empty()
        });
        self.grace.retain(|_, g| {
            let keep = g.until > now;
            if !keep {
                self.release(g.charged);
                self.drop_grace(g.items.len());
                if let Some(log) = &self.log {
                    g.items.iter().for_each(|d| log.pop(d.seq));
                }
            }
            keep
        });
    }

    fn reserve(&self, n: usize) -> bool {
        let max = self.limits.max_queued_bytes;
        self.queued_bytes
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |q| {
                (q + n <= max).then_some(q + n)
            })
            .is_ok()
    }

    fn release(&self, n: usize) {
        self.queued_bytes.fetch_sub(n, Ordering::Relaxed);
    }

    pub fn sizes(&self) -> Sizes {
        Sizes {
            channels: self.channels.len(),
            groups: self.groups.len(),
            queued_bytes: self.queued_bytes.load(Ordering::Relaxed),
        }
    }

    #[cfg(test)]
    fn counts(&self) -> (usize, usize, usize) {
        (self.procs.len(), self.channels.len(), self.groups.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tutti_protocol::decode;

    fn state(capacity: usize) -> State {
        State::new(Limits {
            default_capacity: capacity,
            capacities: vec![],
            group_expiry: Duration::from_secs(60),
            flush_enabled: true,
            grace: Duration::from_secs(5),
            grace_max_bytes: 1 << 20,
            ..Limits::default()
        })
    }

    fn conn(s: &State, key: &str) -> (Arc<Conn>, mpsc::Receiver<Out>) {
        let (tx, rx) = mpsc::channel(8);
        let (c, kept) = s.register(key.into(), None, tx).unwrap();
        for out in s.encode_kept(&kept) {
            assert!(c.push(|| out.frame));
        }
        (c, rx)
    }

    const MIN: Duration = Duration::from_secs(60);

    #[test]
    fn queue_capacity_and_expiry() {
        let s = state(2);
        s.send("q".into(), MIN, &Bytes::from_static(b"1")).unwrap();
        s.send("q".into(), MIN, &Bytes::from_static(b"2")).unwrap();
        assert_eq!(
            s.send("q".into(), MIN, &Bytes::new()),
            Err(ErrorCode::ChannelFull)
        );
        let (c, _rx) = conn(&s, "p!");
        assert_eq!(s.recv(&c, 1, "q".into()).unwrap().unwrap(), "1");
        assert_eq!(s.recv(&c, 2, "q".into()).unwrap().unwrap(), "2");
        assert!(s.recv(&c, 3, "q".into()).unwrap().is_none());
    }

    fn persistent(dir: &std::path::Path, capacity: usize) -> State {
        let limits = Limits {
            default_capacity: capacity,
            ..Limits::default()
        };
        State::open(limits, dir, crate::Fsync::No, 1 << 20).unwrap()
    }

    fn drain(s: &State, c: &Arc<Conn>, channel: &str) -> Vec<Bytes> {
        let mut out = vec![];
        while let Some(p) = s.recv(c, 1, channel.into()).unwrap() {
            out.push(p);
        }
        s.recv_cancel(c, 1);
        out
    }

    #[test]
    fn a_restart_keeps_queued_messages_and_groups() {
        let dir = tempfile::tempdir().unwrap();
        let s = persistent(dir.path(), 100);
        let (c, _rx) = conn(&s, "p!");
        for m in ["1", "2", "3"] {
            s.send("q".into(), MIN, &Bytes::from(m)).unwrap();
        }
        assert_eq!(s.recv(&c, 1, "q".into()).unwrap().unwrap(), "1");
        s.group_add(&c, "g", "worker").unwrap();
        s.group_add(&c, "g", "gone").unwrap();
        s.group_discard(&c, "g", "gone");
        s.close_log();
        drop((c, s));

        let s = persistent(dir.path(), 100);
        s.group_send("g", MIN, &Bytes::from_static(b"to group"));
        let (c, _rx) = conn(&s, "p!");
        assert_eq!(drain(&s, &c, "q"), ["2", "3"]);
        assert_eq!(drain(&s, &c, "worker"), ["to group"]);
        assert!(drain(&s, &c, "gone").is_empty());
    }

    #[test]
    fn a_restart_keeps_grace_buffers_in_order_for_their_peer() {
        let dir = tempfile::tempdir().unwrap();
        let s = persistent(dir.path(), 100);
        let (alice, mallory) = (
            PeerId::from_names(b"ca", b"alice"),
            PeerId::from_names(b"ca", b"mallory"),
        );
        let c = register_as(&s, "p!", &alice).unwrap();
        let (tx, mut old_rx) = mpsc::channel(8);
        let c2 = s.register("q!".into(), None, tx).unwrap().0;
        s.send("x.q!a".into(), MIN, &Bytes::from_static(b"1"))
            .unwrap();
        let unsent: Vec<_> = std::iter::from_fn(|| old_rx.try_recv().ok()).collect();
        s.on_disconnect(&c);
        s.on_disconnect(&c2);
        s.send("x.p!a".into(), MIN, &Bytes::from_static(b"a"))
            .unwrap();
        s.send("x.q!a".into(), MIN, &Bytes::from_static(b"2"))
            .unwrap();
        s.keep_unsent("q!", &unsent);
        s.checkpoint();
        s.send("x.q!a".into(), MIN, &Bytes::from_static(b"3"))
            .unwrap();
        s.close_log();
        drop((c, c2, s));

        let s = persistent(dir.path(), 100);
        assert!(register_as(&s, "p!", &mallory).is_none());
        let (tx, _rx) = mpsc::channel(8);
        let (_c, kept) = s.register("p!".into(), Some(alice), tx).unwrap();
        assert_eq!(kept.len(), 1);
        let (_c, mut rx) = conn(&s, "q!");
        let payloads: Vec<_> = delivered(&mut rx).into_iter().map(|(_, p)| p).collect();
        assert_eq!(payloads, ["1", "2", "3"]);
        s.close_log();
        drop(s);

        let s = persistent(dir.path(), 100);
        assert!(s.grace.is_empty(), "replayed buffers aren't restored again");
    }

    #[test]
    fn a_checkpoint_while_running_keeps_everything() {
        let dir = tempfile::tempdir().unwrap();
        let s = persistent(dir.path(), 100);
        let (c, _rx) = conn(&s, "p!");
        for m in ["1", "2"] {
            s.send("q".into(), MIN, &Bytes::from(m)).unwrap();
        }
        s.checkpoint();
        s.send("q".into(), MIN, &Bytes::from_static(b"3")).unwrap();
        assert_eq!(s.recv(&c, 1, "q".into()).unwrap().unwrap(), "1");
        s.close_log();
        drop((c, s));

        let s = persistent(dir.path(), 100);
        let (c, _rx) = conn(&s, "p!");
        assert_eq!(drain(&s, &c, "q"), ["2", "3"]);
    }

    #[test]
    fn a_lower_capacity_after_restart_drops_the_oldest() {
        let dir = tempfile::tempdir().unwrap();
        let s = persistent(dir.path(), 100);
        for m in ["1", "2", "3"] {
            s.send("q".into(), MIN, &Bytes::from(m)).unwrap();
        }
        s.close_log();
        drop(s);
        let s = persistent(dir.path(), 2);
        s.close_log();
        drop(s);
        let s = persistent(dir.path(), 100);
        let (c, _rx) = conn(&s, "p!");
        assert_eq!(drain(&s, &c, "q"), ["2", "3"]);
    }

    #[test]
    fn flush_is_persisted() {
        let dir = tempfile::tempdir().unwrap();
        let s = persistent(dir.path(), 100);
        let (c, _rx) = conn(&s, "p!");
        s.send("q".into(), MIN, &Bytes::from_static(b"1")).unwrap();
        s.group_add(&c, "g", "worker").unwrap();
        s.flush().unwrap();
        s.close_log();
        drop((c, s));
        let s = persistent(dir.path(), 100);
        assert_eq!(s.sizes().channels + s.sizes().groups, 0);
    }

    fn delivered(rx: &mut mpsc::Receiver<Out>) -> Vec<(Vec<String>, Bytes)> {
        let mut out = vec![];
        while let Ok(Out { frame, .. }) = rx.try_recv() {
            if let Ok(Frame::Deliver { local_ids, payload }) = decode(&frame) {
                out.push((local_ids, payload));
            }
        }
        out
    }

    #[test]
    fn grace_buffer_replays_in_order_on_reconnect() {
        let s = state(10);
        let (c, _rx) = conn(&s, "p!");
        s.group_add(&c, "g", "x.p!b").unwrap();
        s.on_disconnect(&c);
        s.send("x.p!a".into(), MIN, &Bytes::from_static(b"1"))
            .unwrap();
        s.group_send("g", MIN, &Bytes::from_static(b"2"));
        s.send(
            "x.other!a".into(),
            MIN,
            &Bytes::from_static(b"never connected"),
        )
        .unwrap();
        let (_c, mut rx) = conn(&s, "p!");
        s.send("x.p!a".into(), MIN, &Bytes::from_static(b"3"))
            .unwrap();
        let got = delivered(&mut rx);
        let payloads: Vec<_> = got.iter().map(|(_, p)| p.clone()).collect();
        assert_eq!(payloads, ["1", "2", "3"]);
        assert_eq!(got[1].0, ["b"]);
        assert!(s.grace.is_empty(), "the buffer is gone once replayed");
    }

    fn register_as(s: &State, key: &str, peer: &PeerId) -> Option<Arc<Conn>> {
        let (tx, _rx) = mpsc::channel(8);
        s.register(key.into(), Some(peer.clone()), tx)
            .map(|(c, _)| c)
    }

    #[test]
    fn grace_window_refuses_another_peer() {
        let s = state(10);
        let (alice, mallory) = (
            PeerId::from_names(b"ca", b"alice"),
            PeerId::from_names(b"ca", b"mallory"),
        );
        let c = register_as(&s, "p!", &alice).unwrap();
        s.on_disconnect(&c);
        assert!(register_as(&s, "p!", &mallory).is_none());
    }

    #[test]
    fn grace_window_admits_the_same_peer() {
        let s = state(10);
        let alice = PeerId::from_names(b"ca", b"alice");
        let c = register_as(&s, "p!", &alice).unwrap();
        s.on_disconnect(&c);
        s.send("x.p!a".into(), MIN, &Bytes::from_static(b"1"))
            .unwrap();
        let (tx, _rx) = mpsc::channel(8);
        let (_c, kept) = s.register("p!".into(), Some(alice), tx).unwrap();
        assert_eq!(kept.len(), 1);
    }

    #[test]
    fn refused_peer_leaves_the_grace_buffer() {
        let s = state(10);
        let (alice, mallory) = (
            PeerId::from_names(b"ca", b"alice"),
            PeerId::from_names(b"ca", b"mallory"),
        );
        let c = register_as(&s, "p!", &alice).unwrap();
        s.on_disconnect(&c);
        s.send("x.p!a".into(), MIN, &Bytes::from_static(b"1"))
            .unwrap();
        assert!(register_as(&s, "p!", &mallory).is_none());
        let (tx, _rx) = mpsc::channel(8);
        let (_c, kept) = s.register("p!".into(), Some(alice), tx).unwrap();
        assert_eq!(kept.len(), 1);
    }

    #[test]
    fn expired_grace_admits_another_peer() {
        let s = State::new(Limits {
            grace: Duration::from_millis(1),
            ..Limits::default()
        });
        let (alice, mallory) = (
            PeerId::from_names(b"ca", b"alice"),
            PeerId::from_names(b"ca", b"mallory"),
        );
        let c = register_as(&s, "p!", &alice).unwrap();
        s.on_disconnect(&c);
        std::thread::sleep(Duration::from_millis(5));
        assert!(register_as(&s, "p!", &mallory).is_some());
    }

    #[test]
    fn grace_buffer_larger_than_outbound_queue_is_kept_whole() {
        let s = state(10);
        let (c, _rx) = conn(&s, "p!");
        s.on_disconnect(&c);
        for i in 0..1000u32 {
            s.send("x.p!a".into(), MIN, &Bytes::from(i.to_string()))
                .unwrap();
        }
        let (tx, mut rx) = mpsc::channel(8);
        let (_c, kept) = s.register("p!".into(), None, tx).unwrap();
        s.send("x.p!a".into(), MIN, &Bytes::from_static(b"after"))
            .unwrap();
        let want: Vec<_> = (0..1000u32).map(|i| Bytes::from(i.to_string())).collect();
        let got: Vec<_> = kept.into_iter().map(|d| d.payload).collect();
        assert_eq!(got, want);
        let after: Vec<_> = delivered(&mut rx).into_iter().map(|(_, p)| p).collect();
        assert_eq!(after, ["after"]);
    }

    #[test]
    fn unsent_delivers_go_to_the_grace_buffer_first() {
        let s = state(10);
        let (c, mut old_rx) = conn(&s, "p!");
        s.send("x.p!a".into(), MIN, &Bytes::from_static(b"1"))
            .unwrap();
        s.send("x.p!a".into(), MIN, &Bytes::from_static(b"2"))
            .unwrap();
        let mut unsent = vec![];
        while let Ok(frame) = old_rx.try_recv() {
            unsent.push(frame);
        }
        s.on_disconnect(&c);
        s.send("x.p!a".into(), MIN, &Bytes::from_static(b"3"))
            .unwrap();
        s.keep_unsent("p!", &unsent);
        let (_c, mut rx) = conn(&s, "p!");
        let payloads: Vec<_> = delivered(&mut rx).into_iter().map(|(_, p)| p).collect();
        assert_eq!(payloads, ["1", "2", "3"]);
    }

    #[test]
    fn unsent_delivers_keep_their_expiry() {
        let s = state(10);
        let (c, _rx) = conn(&s, "p!");
        s.on_disconnect(&c);
        let out = |payload: &[u8], expires| Out {
            frame: encode_deliver(&["a"], payload),
            expires: Some(expires),
        };
        let now = Instant::now();
        s.keep_unsent("p!", &[out(b"old", now), out(b"new", now + MIN)]);
        assert_eq!(s.metrics.dropped_grace.load(Ordering::Relaxed), 1);
        let (_c, mut rx) = conn(&s, "p!");
        let payloads: Vec<_> = delivered(&mut rx).into_iter().map(|(_, p)| p).collect();
        assert_eq!(payloads, ["new"]);
    }

    #[test]
    fn grace_buffer_expires_and_is_bounded() {
        let mut s = state(10);
        s.limits.grace_max_bytes = 4;
        let (c, _rx) = conn(&s, "p!");
        s.on_disconnect(&c);
        for payload in [&b"12"[..], b"34", b"56", b"too large"] {
            s.send("x.p!a".into(), MIN, &Bytes::copy_from_slice(payload))
                .unwrap();
        }
        let (c, mut rx) = conn(&s, "p!");
        let payloads: Vec<_> = delivered(&mut rx).into_iter().map(|(_, p)| p).collect();
        assert_eq!(payloads, ["34", "56"], "oldest dropped to fit");
        let dropped = || s.metrics.dropped_grace.load(Ordering::Relaxed);
        assert_eq!(dropped(), 2);

        s.on_disconnect(&c);
        s.send("x.p!a".into(), MIN, &Bytes::from_static(b"kept"))
            .unwrap();
        s.sweep_at(Instant::now() + Duration::from_secs(6));
        assert_eq!(dropped(), 3, "expired with its buffer");
        s.send("x.p!a".into(), MIN, &Bytes::from_static(b"late"))
            .unwrap();
        assert_eq!(dropped(), 4, "no buffer");
        let (_c, mut rx) = conn(&s, "p!");
        assert!(
            delivered(&mut rx).is_empty(),
            "away longer than the grace period"
        );
    }

    #[test]
    fn disconnect_cleans_up_waiters_and_procs() {
        let s = state(10);
        let (c, _rx) = conn(&s, "p!");
        assert!(s.recv(&c, 1, "q".into()).unwrap().is_none());
        assert_eq!(s.counts(), (1, 1, 0));
        s.on_disconnect(&c);
        assert_eq!(s.counts(), (0, 0, 0));
    }

    #[test]
    fn cancelled_waiter_is_skipped() {
        let s = state(10);
        let (a, mut rx_a) = conn(&s, "a!");
        let (b, mut rx_b) = conn(&s, "b!");
        assert!(s.recv(&a, 1, "q".into()).unwrap().is_none());
        assert!(s.recv(&b, 2, "q".into()).unwrap().is_none());
        s.recv_cancel(&a, 1);
        s.send("q".into(), MIN, &Bytes::from_static(b"x")).unwrap();
        assert!(rx_a.try_recv().is_err());
        let frame = decode(&rx_b.try_recv().unwrap().frame).unwrap();
        assert_eq!(
            frame,
            Frame::RecvResult {
                req_id: 2,
                payload: Bytes::from_static(b"x")
            }
        );
    }

    #[test]
    fn delivers_are_split_to_fit_max_frame_length() {
        let s = State::new(Limits {
            max_frame_length: 200,
            ..Limits::default()
        });
        let (c, mut rx) = conn(&s, "p!");
        let ids: Vec<String> = (0..40).map(|i| format!("{i:0>20}")).collect();
        for id in &ids {
            s.group_add(&c, "g", &format!("x.p!{id}")).unwrap();
        }
        s.group_send("g", MIN, &Bytes::from_static(b"hi"));
        let mut got = vec![];
        while let Ok(Out { frame, .. }) = rx.try_recv() {
            assert!(frame.len() <= 200, "{}", frame.len());
            let Ok(Frame::Deliver { local_ids, .. }) = decode(&frame) else {
                panic!()
            };
            got.extend(local_ids);
        }
        got.sort();
        assert_eq!(got, ids);

        s.send("x.p!a".into(), MIN, &Bytes::from(vec![0; 300]))
            .unwrap();
        assert!(rx.try_recv().is_err());
        assert_eq!(s.metrics.dropped_too_large.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn waiter_with_a_full_queue_is_closed_and_the_message_kept() {
        let s = state(10);
        let (a, _rx_a) = conn(&s, "a!");
        let (b, mut rx_b) = conn(&s, "b!");
        while a.push(|| Bytes::from_static(b"filler")) {}
        assert!(s.recv(&a, 1, "q".into()).unwrap().is_none());
        assert!(s.recv(&a, 2, "r".into()).unwrap().is_none());
        assert!(s.recv(&b, 3, "q".into()).unwrap().is_none());
        s.send("q".into(), MIN, &Bytes::from_static(b"x")).unwrap();
        assert!(a.closed.is_cancelled(), "RECV 1 is lost: a must reconnect");
        assert!(matches!(
            decode(&rx_b.try_recv().unwrap().frame),
            Ok(Frame::RecvResult { req_id: 3, .. })
        ));

        let (c, _rx_c) = conn(&s, "c!");
        assert!(s.recv(&c, 4, "q".into()).unwrap().is_none());
        while c.push(|| Bytes::from_static(b"filler")) {}
        s.flush().unwrap();
        assert!(c.closed.is_cancelled(), "no room for ERR flushed");
    }

    #[test]
    fn group_send_follows_joins_and_leaves() {
        let s = state(10);
        let (c, mut rx) = conn(&s, "p!");
        let ids = |rx: &mut mpsc::Receiver<Out>| {
            let mut ids: Vec<String> = delivered(rx).into_iter().flat_map(|d| d.0).collect();
            ids.sort();
            ids
        };
        s.group_add(&c, "g", "x.p!a").unwrap();
        s.group_send("g", MIN, &Bytes::from_static(b"1"));
        assert_eq!(ids(&mut rx), ["a"]);
        s.group_add(&c, "g", "x.p!b").unwrap();
        s.group_add(&c, "g", "q").unwrap();
        s.group_send("g", MIN, &Bytes::from_static(b"2"));
        assert_eq!(ids(&mut rx), ["a", "b"]);
        assert_eq!(s.recv(&c, 1, "q".into()).unwrap().unwrap(), "2");
        s.group_discard(&c, "g", "x.p!a");
        s.group_send("g", MIN, &Bytes::from_static(b"3"));
        assert_eq!(ids(&mut rx), ["b"]);
    }

    #[test]
    fn globs_follow_fnmatch() {
        for (glob, name, want) in [
            ("asgi.http.*", "asgi.http.request", true),
            ("asgi.http.*", "asgi.http.", true),
            ("asgi.http.*", "asgi.websocket", false),
            ("*", "", true),
            ("a?c", "abc", true),
            ("a?c", "ac", false),
            ("*.req*", "x.y.request", true),
            ("a*b*c", "aXbYbZc", true),
            ("a*b*c", "aXbYbZ", false),
            ("[ab]x", "bx", true),
            ("[!ab]x", "bx", false),
            ("[!ab]x", "cx", true),
            ("[ab", "[ab", true),
            ("[]a]x", "]x", true),
            ("[!]a]x", "]x", false),
            ("[!]a]x", "bx", true),
            ("[!]", "[!]", true),
            ("[!]", "x", false),
            ("worker", "worker", true),
            ("worker", "worker2", false),
        ] {
            assert_eq!(
                glob_match(glob.as_bytes(), name.as_bytes()),
                want,
                "{glob} {name}"
            );
        }
        let limits = Limits {
            default_capacity: 1,
            capacities: vec![("a.*".into(), 5), ("a.b".into(), 9)],
            group_expiry: MIN,
            flush_enabled: true,
            grace: Duration::ZERO,
            grace_max_bytes: 0,
            ..Limits::default()
        };
        assert_eq!(limits.capacity("a.b"), 5);
        assert_eq!(limits.capacity("c"), 1);
    }

    #[test]
    fn group_limits() {
        let s = State::new(Limits {
            max_members_per_group: 2,
            max_groups_per_conn: 3,
            ..Limits::default()
        });
        let (a, _ra) = conn(&s, "a!");
        let (b, _rb) = conn(&s, "b!");
        s.group_add(&a, "g", "x").unwrap();
        s.group_add(&a, "g", "y").unwrap();
        s.group_add(&a, "g", "y").unwrap();
        assert_eq!(s.group_add(&b, "g", "z"), Err(ErrorCode::LimitExceeded));
        s.group_add(&a, "h", "x").unwrap();
        assert_eq!(s.group_add(&a, "i", "x"), Err(ErrorCode::LimitExceeded));
        s.group_discard(&b, "g", "x");
        s.group_add(&a, "i", "x").unwrap();
    }

    #[test]
    fn group_limit_per_process_survives_a_reconnect() {
        let s = State::new(Limits {
            max_groups_per_conn: 2,
            group_expiry: MIN,
            ..Limits::default()
        });
        let (a, _ra) = conn(&s, "a!");
        s.group_add(&a, "g", "x").unwrap();
        s.group_add(&a, "h", "x").unwrap();
        s.on_disconnect(&a);
        let (a, _ra) = conn(&s, "a!");
        assert_eq!(s.group_add(&a, "i", "x"), Err(ErrorCode::LimitExceeded));
        s.sweep_at(Instant::now() + Duration::from_secs(62));
        assert!(s.added.is_empty());
        s.group_add(&a, "i", "x").unwrap();
    }

    #[test]
    fn queued_bytes_limit() {
        let s = State::new(Limits {
            max_queued_bytes: cost(1, 4) + cost(1, 0),
            ..Limits::default()
        });
        s.send("q".into(), MIN, &Bytes::from_static(b"123"))
            .unwrap();
        assert_eq!(
            s.send("q".into(), MIN, &Bytes::from_static(b"45")),
            Err(ErrorCode::LimitExceeded)
        );
        let (c, _rx) = conn(&s, "c!");
        assert_eq!(s.recv(&c, 1, "q".into()).unwrap().unwrap(), "123");
        s.send("q".into(), MIN, &Bytes::from_static(b"45")).unwrap();
        s.flush().unwrap();
        assert_eq!(s.queued_bytes.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn empty_messages_still_count_against_queued_bytes() {
        let s = State::new(Limits {
            max_queued_bytes: 10_000,
            ..Limits::default()
        });
        let sent = (0..10_000)
            .take_while(|i| s.send(format!("q{i}"), MIN, &Bytes::new()).is_ok())
            .count();
        assert!(sent < 200, "{sent}");
        s.flush().unwrap();
        assert_eq!(s.queued_bytes.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn queued_bytes_return_to_zero() {
        let s = state(10);
        let (c, _rx) = conn(&s, "p!");
        s.send("q".into(), MIN, &Bytes::from_static(b"abc"))
            .unwrap();
        s.on_disconnect(&c);
        s.send("x.p!a".into(), MIN, &Bytes::from_static(b"de"))
            .unwrap();
        assert!(s.queued_bytes.load(Ordering::Relaxed) > 5);
        let (c, _rx) = conn(&s, "p!");
        assert!(s.recv(&c, 1, "q".into()).unwrap().is_some());
        assert_eq!(s.queued_bytes.load(Ordering::Relaxed), 0);
        s.send("q".into(), Duration::ZERO, &Bytes::from_static(b"abc"))
            .unwrap();
        s.sweep_at(Instant::now() + Duration::from_secs(2));
        assert_eq!(s.queued_bytes.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn recv_waiters_per_connection_are_capped() {
        let s = State::new(Limits {
            max_recv_waiters: 2,
            ..Limits::default()
        });
        let (c, _rx) = conn(&s, "p!");
        assert!(s.recv(&c, 1, "a".into()).unwrap().is_none());
        assert!(s.recv(&c, 2, "b".into()).unwrap().is_none());
        assert_eq!(s.recv(&c, 3, "c".into()), Err(ErrorCode::LimitExceeded));
        s.recv_cancel(&c, 1);
        assert!(s.recv(&c, 3, "c".into()).unwrap().is_none());
    }

    #[test]
    fn ttl_is_clamped() {
        let s = State::new(Limits {
            max_ttl: Duration::from_secs(10),
            ..Limits::default()
        });
        s.send("q".into(), Duration::from_secs(1 << 30), &Bytes::new())
            .unwrap();
        s.sweep_at(Instant::now() + Duration::from_secs(12));
        assert_eq!(s.counts(), (0, 0, 0));
    }

    #[test]
    fn sweep_drops_expired() {
        let s = State::new(Limits {
            default_capacity: 10,
            capacities: vec![],
            group_expiry: Duration::ZERO,
            flush_enabled: true,
            grace: Duration::ZERO,
            grace_max_bytes: 0,
            ..Limits::default()
        });
        s.send("q".into(), Duration::ZERO, &Bytes::new()).unwrap();
        let (gc, _grx) = conn(&s, "gc!");
        s.group_add(&gc, "g", "q").unwrap();
        assert_eq!(s.counts(), (1, 1, 1));
        s.sweep();
        assert_eq!(
            s.counts(),
            (1, 1, 1),
            "TTL 0 lives until the next whole second"
        );
        s.sweep_at(Instant::now() + Duration::from_secs(2));
        assert_eq!(s.counts(), (1, 0, 0));
    }
}
