//! Broker state: connected processes, normal-channel queues with their waiters, groups.
//!
//! Lock order: a `channels` or `groups` shard first, then a connection's `recv_waits`
//! mutex; a `grace` shard before a `procs` shard. Never the other way round, and never
//! hold a guard across an `.await`.

use std::collections::HashSet;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use bytes::Bytes;
use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use tokio::sync::mpsc;
use tutti_protocol::names::split_specific;
use tutti_protocol::{decode, encode, ErrorCode, Frame};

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
    /// Memberships one connection may have added (that still exist).
    pub max_groups_per_conn: usize,
    /// Payload bytes buffered across all queues and grace buffers.
    pub max_queued_bytes: usize,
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
            // `len`: how far the pattern advances (1, or a whole `[...]` class).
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
    let Some(end) = pattern
        .iter()
        .skip(2)
        .position(|b| *b == b']')
        .map(|i| i + 2)
    else {
        return (c == b'[').then_some(1);
    };
    let (negate, set) = match pattern[1] {
        b'!' => (true, &pattern[2..end]),
        _ => (false, &pattern[1..end]),
    };
    (set.contains(&c) != negate).then_some(end + 1)
}

/// A connected client, shared between its connection task and the state.
pub struct Conn {
    pub id: u64,
    pub proc_key: String,
    tx: mpsc::Sender<Bytes>,
    /// Outstanding RECVs: req_id → channel. Lets RECV_CANCEL and disconnect find waiters.
    recv_waits: Mutex<HashMap<u32, String>>,
    /// Memberships this connection added: `--max-groups-per-conn` counts these.
    added: Mutex<HashSet<(String, String)>>,
}

impl Conn {
    /// Queues a frame without waiting. False if the outbound queue is full or closed;
    /// `frame` only runs (encodes) once a slot is reserved, so drops cost no encoding.
    pub fn push(&self, frame: impl FnOnce() -> Bytes) -> bool {
        match self.tx.try_reserve() {
            Ok(permit) => {
                permit.send(frame());
                true
            }
            Err(_) => false,
        }
    }

    /// Queues an encoded frame, waiting for room. False if the writer is gone.
    pub async fn send(&self, frame: Bytes) -> bool {
        self.tx.send(frame).await.is_ok()
    }

    fn waits(&self) -> MutexGuard<'_, HashMap<u32, String>> {
        // A poisoned map is still a valid map: a panic elsewhere doesn't corrupt it.
        self.recv_waits
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn added(&self) -> MutexGuard<'_, HashSet<(String, String)>> {
        self.added
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

struct Waiter {
    conn: Arc<Conn>,
    req_id: u32,
}

#[derive(Default)]
struct Channel {
    items: VecDeque<(Instant, Bytes)>,
    /// Only non-empty while `items` has no live message.
    waiters: VecDeque<Waiter>,
}

impl Channel {
    fn is_idle(&self) -> bool {
        self.items.is_empty() && self.waiters.is_empty()
    }

    /// Pops the first live message, dropping expired ones; returns the bytes freed too.
    fn pop_live(&mut self, now: Instant, expired: &AtomicU64) -> (Option<Bytes>, usize) {
        let mut freed = 0;
        while let Some((expires, payload)) = self.items.pop_front() {
            freed += payload.len();
            if expires > now {
                return (Some(payload), freed);
            }
            crate::metrics::inc(expired);
        }
        (None, freed)
    }

    /// Drops expired messages; returns the bytes freed.
    fn drop_expired(&mut self, now: Instant, expired: &AtomicU64) -> usize {
        let mut freed = 0;
        self.items.retain(|(expires, payload)| {
            let keep = *expires > now;
            if !keep {
                freed += payload.len();
                crate::metrics::inc(expired);
            }
            keep
        });
        freed
    }
}

/// Messages for a disconnected process, kept until it reconnects or `until` passes.
struct Grace {
    until: Instant,
    items: VecDeque<(Instant, Vec<String>, Bytes)>,
    bytes: usize,
}

pub struct State {
    limits: Limits,
    next_conn_id: AtomicU64,
    procs: DashMap<String, Arc<Conn>>,
    channels: DashMap<String, Channel>,
    groups: DashMap<String, HashMap<String, Instant>>,
    /// Grace buffers of disconnected processes, by process key.
    grace: DashMap<String, Grace>,
    /// Payload bytes in `channels` and `grace`, against `max_queued_bytes`.
    queued_bytes: AtomicUsize,
    pub metrics: crate::metrics::Metrics,
}

impl State {
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            next_conn_id: AtomicU64::new(1),
            procs: DashMap::new(),
            channels: DashMap::new(),
            groups: DashMap::new(),
            grace: DashMap::new(),
            queued_bytes: AtomicUsize::new(0),
            metrics: crate::metrics::Metrics::default(),
        }
    }

    /// Registers a process. `None` if its key is already connected. Messages kept for
    /// it while it was away are queued first, ahead of anything sent from now on.
    pub fn register(&self, proc_key: String, tx: mpsc::Sender<Bytes>) -> Option<Arc<Conn>> {
        // Held until the process is in `procs`: a concurrent `deliver` waits on it.
        let grace = self.grace.entry(proc_key.clone());
        let Entry::Vacant(slot) = self.procs.entry(proc_key) else {
            return None;
        };
        let conn = Arc::new(Conn {
            id: self.next_conn_id.fetch_add(1, Ordering::Relaxed),
            proc_key: slot.key().clone(),
            tx,
            recv_waits: Mutex::new(HashMap::new()),
            added: Mutex::new(HashSet::new()),
        });
        if let Entry::Occupied(kept) = grace {
            let now = Instant::now();
            let kept = kept.remove();
            self.release(kept.bytes);
            for (expires, local_ids, payload) in kept.items {
                if expires > now {
                    self.push_deliver(&conn, local_ids, payload);
                }
            }
        }
        slot.insert(conn.clone());
        Some(conn)
    }

    /// Forgets a connection and its waiters, and opens its grace buffer. Group
    /// memberships stay until they expire, so a process reconnecting with the same key
    /// keeps its groups.
    pub fn on_disconnect(&self, conn: &Conn) {
        let grace = self.grace.entry(conn.proc_key.clone());
        let removed = self
            .procs
            .remove_if(&conn.proc_key, |_, c| c.id == conn.id)
            .is_some();
        if removed && !self.limits.grace.is_zero() {
            grace.or_insert(Grace {
                until: Instant::now() + self.limits.grace,
                items: VecDeque::new(),
                bytes: 0,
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
    pub fn send(&self, channel: &str, ttl: Duration, payload: Bytes) -> Result<(), ErrorCode> {
        match split_specific(channel) {
            Some((proc_key, local_id)) => {
                self.deliver(proc_key, vec![local_id.to_owned()], ttl, payload);
                Ok(())
            }
            None => self.send_normal(channel, ttl, payload),
        }
    }

    fn send_normal(&self, channel: &str, ttl: Duration, payload: Bytes) -> Result<(), ErrorCode> {
        let now = Instant::now();
        let mut ch = self.channels.entry(channel.to_owned()).or_default();
        while let Some(waiter) = ch.waiters.pop_front() {
            // Not in its map any more: cancelled concurrently, skip it.
            if waiter.conn.waits().remove(&waiter.req_id).is_none() {
                continue;
            }
            let frame = || {
                encode(&Frame::RecvResult {
                    req_id: waiter.req_id,
                    payload: payload.clone(),
                })
            };
            if waiter.conn.push(frame) {
                return Ok(());
            }
            // ponytail: a waiter whose outbound queue is full loses its RECV (it hangs until
            // cancelled); close slow consumers instead if this shows up in practice.
            self.metrics
                .dropped_slow_consumer
                .fetch_add(1, Ordering::Relaxed);
        }
        let capacity = self.limits.capacity(channel);
        if ch.items.len() >= capacity {
            // Expired items still count until removed; drop them before refusing.
            let freed = ch.drop_expired(now, &self.metrics.dropped_expired);
            self.release(freed);
            if ch.items.len() >= capacity {
                crate::metrics::inc(&self.metrics.dropped_capacity);
                return Err(ErrorCode::ChannelFull);
            }
        }
        if !self.reserve(payload.len()) {
            return Err(ErrorCode::LimitExceeded);
        }
        // Copy: `payload` is a slice of the connection's read buffer, and keeping it
        // queued would pin that whole buffer in memory.
        ch.items.push_back((
            tutti_protocol::expiry_deadline(ttl),
            Bytes::copy_from_slice(&payload),
        ));
        Ok(())
    }

    /// RECV on a normal channel: a message now, or `None` after registering a waiter.
    pub fn recv(&self, conn: &Arc<Conn>, req_id: u32, channel: &str) -> Option<Bytes> {
        let mut ch = self.channels.entry(channel.to_owned()).or_default();
        let (payload, freed) = ch.pop_live(Instant::now(), &self.metrics.dropped_expired);
        self.release(freed);
        if payload.is_some() {
            return payload;
        }
        conn.waits().insert(req_id, channel.to_owned());
        ch.waiters.push_back(Waiter {
            conn: conn.clone(),
            req_id,
        });
        None
    }

    pub fn recv_cancel(&self, conn: &Conn, req_id: u32) {
        let channel = conn.waits().remove(&req_id);
        if let Some(channel) = channel {
            self.drop_waiter(&channel, conn.id, req_id);
        }
    }

    /// GROUP_ADD from `conn`. `LimitExceeded` if the group is full, or `conn` has added
    /// `max_groups_per_conn` memberships that still exist.
    pub fn group_add(&self, conn: &Conn, group: &str, channel: &str) -> Result<(), ErrorCode> {
        let key = (group.to_owned(), channel.to_owned());
        let max = self.limits.max_groups_per_conn;
        let at_limit = {
            let added = conn.added();
            !added.contains(&key) && added.len() >= max
        };
        if at_limit {
            // Forget memberships that have expired or were discarded by others since. The
            // set leaves its mutex meanwhile: lock order puts `groups` first.
            let mut added = std::mem::take(&mut *conn.added());
            added.retain(|(g, c)| self.groups.get(g).is_some_and(|m| m.contains_key(c)));
            let full = added.len() >= max;
            conn.added().extend(added);
            if full {
                return Err(ErrorCode::LimitExceeded);
            }
        }
        let now = Instant::now();
        let mut members = self.groups.entry(key.0.clone()).or_default();
        if !members.contains_key(channel) && members.len() >= self.limits.max_members_per_group {
            members.retain(|_, expires| *expires > now);
            if members.len() >= self.limits.max_members_per_group {
                return Err(ErrorCode::LimitExceeded);
            }
        }
        let expires = tutti_protocol::expiry_deadline(self.limits.group_expiry);
        members.insert(key.1.clone(), expires);
        drop(members);
        conn.added().insert(key);
        Ok(())
    }

    pub fn group_discard(&self, conn: &Conn, group: &str, channel: &str) {
        conn.added().remove(&(group.to_owned(), channel.to_owned()));
        if let Some(mut members) = self.groups.get_mut(group) {
            members.remove(channel);
        }
        self.groups
            .remove_if(group, |_, members| members.is_empty());
    }

    /// GROUP_SEND: one DELIVER per connected process, normal members enqueued as SEND.
    pub fn group_send(&self, group: &str, ttl: Duration, payload: Bytes) {
        let now = Instant::now();
        let mut by_proc: HashMap<String, Vec<String>> = HashMap::new();
        let mut normal = Vec::new();
        if let Some(mut members) = self.groups.get_mut(group) {
            members.retain(|_, expires| *expires > now);
            for channel in members.keys() {
                match split_specific(channel) {
                    Some((proc_key, local_id)) => by_proc
                        .entry(proc_key.to_owned())
                        .or_default()
                        .push(local_id.to_owned()),
                    None => normal.push(channel.clone()),
                }
            }
        }
        for (proc_key, local_ids) in by_proc {
            self.deliver(&proc_key, local_ids, ttl, payload.clone());
        }
        for channel in normal {
            // channels_redis ignores full channels in group_send too.
            let _ = self.send_normal(&channel, ttl, payload.clone());
        }
    }

    /// DELIVER to a process. If it's disconnected, into its grace buffer; dropped if it
    /// has none (never connected, or away too long) or its outbound queue is full.
    fn deliver(&self, proc_key: &str, local_ids: Vec<String>, ttl: Duration, payload: Bytes) {
        if let Some(conn) = self.procs.get(proc_key).map(|c| c.clone()) {
            return self.push_deliver(&conn, local_ids, payload);
        }
        let Some(mut grace) = self.grace.get_mut(proc_key) else {
            // It may have just reconnected, taking its grace buffer with it.
            if let Some(conn) = self.procs.get(proc_key).map(|c| c.clone()) {
                self.push_deliver(&conn, local_ids, payload);
            }
            return;
        };
        let now = Instant::now();
        let max = self.limits.grace_max_bytes;
        if grace.until <= now || payload.len() > max {
            return;
        }
        while grace.bytes + payload.len() > max {
            let Some((_, _, old)) = grace.items.pop_front() else {
                break;
            };
            grace.bytes -= old.len();
            self.release(old.len());
        }
        if !self.reserve(payload.len()) {
            return;
        }
        let expires = tutti_protocol::expiry_deadline(ttl).min(grace.until);
        grace.bytes += payload.len();
        // Copy, as in `send_normal`: don't pin the connection's read buffer.
        grace
            .items
            .push_back((expires, local_ids, Bytes::copy_from_slice(&payload)));
    }

    /// DELIVERs a dead connection never wrote, oldest first: back into its grace buffer,
    /// ahead of anything newer. Other frames (replies) die with the connection.
    pub fn keep_unsent(&self, proc_key: &str, frames: Vec<Bytes>) {
        let delivers: Vec<_> = frames
            .iter()
            .filter_map(|f| match decode(f) {
                Ok(Frame::Deliver { local_ids, payload }) => Some((local_ids, payload)),
                _ => None,
            })
            .collect();
        if delivers.is_empty() {
            return;
        }
        let Entry::Occupied(mut grace) = self.grace.entry(proc_key.to_owned()) else {
            // ponytail: no buffer (grace off, or the process already came back and took
            // it): hand them to the new connection, behind what it already got.
            if let Some(conn) = self.procs.get(proc_key).map(|c| c.clone()) {
                for (local_ids, payload) in delivers {
                    self.push_deliver(&conn, local_ids, payload);
                }
            }
            return;
        };
        let grace = grace.get_mut();
        let until = grace.until;
        if until <= Instant::now() {
            return;
        }
        for (local_ids, payload) in delivers.into_iter().rev() {
            // These are the oldest: at the byte cap, they're the ones to drop.
            if grace.bytes + payload.len() > self.limits.grace_max_bytes
                || !self.reserve(payload.len())
            {
                break;
            }
            grace.bytes += payload.len();
            grace
                .items
                .push_front((until, local_ids, Bytes::copy_from_slice(&payload)));
        }
    }

    fn push_deliver(&self, conn: &Conn, local_ids: Vec<String>, payload: Bytes) {
        let proc_key = conn.proc_key.as_str();
        // ponytail: encodes (copies) the payload once per process; write header and
        // payload as separate Bytes if profiling shows it (Phase 6).
        if !conn.push(|| encode(&Frame::Deliver { local_ids, payload })) {
            let n = self
                .metrics
                .dropped_slow_consumer
                .fetch_add(1, Ordering::Relaxed);
            if n.is_power_of_two() {
                tracing::warn!(
                    proc_key,
                    dropped_total = n + 1,
                    "slow consumer: dropped DELIVER"
                );
            }
        }
    }

    /// FLUSH: clears queues and groups. Waiters get ERR internal "flushed".
    pub fn flush(&self) -> Result<(), ErrorCode> {
        if !self.limits.flush_enabled {
            return Err(ErrorCode::NotSupported);
        }
        self.groups.clear();
        self.grace.retain(|_, g| {
            g.items.clear();
            self.release(std::mem::take(&mut g.bytes));
            true
        });
        self.channels.retain(|_, ch| {
            for w in ch.waiters.drain(..) {
                if w.conn.waits().remove(&w.req_id).is_some() {
                    let message = "flushed".to_owned();
                    w.conn.push(|| {
                        encode(&Frame::Err {
                            req_id: w.req_id,
                            code: ErrorCode::Internal,
                            message,
                        })
                    });
                }
            }
            self.release(ch.items.iter().map(|(_, p)| p.len()).sum());
            false
        });
        Ok(())
    }

    /// Drops expired messages and memberships, and empty queues and groups.
    // ponytail: walks every entry each tick; bound the work per tick if maps get huge.
    pub fn sweep(&self) {
        self.sweep_at(Instant::now());
    }

    fn sweep_at(&self, now: Instant) {
        self.channels.retain(|_, ch| {
            self.release(ch.drop_expired(now, &self.metrics.dropped_expired));
            !ch.is_idle()
        });
        self.groups.retain(|_, members| {
            members.retain(|_, expires| *expires > now);
            !members.is_empty()
        });
        self.grace.retain(|_, g| {
            let keep = g.until > now;
            if !keep {
                self.release(g.bytes);
            }
            keep
        });
    }

    /// Counts `n` more buffered bytes, unless that would pass `max_queued_bytes`.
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

    /// Normal channels, groups and queued payload bytes, for the metrics.
    pub fn sizes_for_metrics(&self) -> (usize, usize, usize) {
        (
            self.channels.len(),
            self.groups.len(),
            self.queued_bytes.load(Ordering::Relaxed),
        )
    }

    #[cfg(test)]
    fn sizes(&self) -> (usize, usize, usize) {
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

    fn conn(s: &State, key: &str) -> (Arc<Conn>, mpsc::Receiver<Bytes>) {
        let (tx, rx) = mpsc::channel(8);
        (s.register(key.into(), tx).unwrap(), rx)
    }

    const MIN: Duration = Duration::from_secs(60);

    #[test]
    fn queue_capacity_and_expiry() {
        let s = state(2);
        s.send("q", MIN, Bytes::from_static(b"1")).unwrap();
        s.send("q", MIN, Bytes::from_static(b"2")).unwrap();
        assert_eq!(s.send("q", MIN, Bytes::new()), Err(ErrorCode::ChannelFull));
        let (c, _rx) = conn(&s, "p!");
        assert_eq!(s.recv(&c, 1, "q").unwrap(), "1");
        assert_eq!(s.recv(&c, 2, "q").unwrap(), "2");
        assert!(s.recv(&c, 3, "q").is_none());
    }

    fn delivered(rx: &mut mpsc::Receiver<Bytes>) -> Vec<(Vec<String>, Bytes)> {
        let mut out = vec![];
        while let Ok(frame) = rx.try_recv() {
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
        s.send("x.p!a", MIN, Bytes::from_static(b"1")).unwrap();
        s.group_send("g", MIN, Bytes::from_static(b"2"));
        s.send("x.other!a", MIN, Bytes::from_static(b"never connected"))
            .unwrap();
        let (_c, mut rx) = conn(&s, "p!");
        s.send("x.p!a", MIN, Bytes::from_static(b"3")).unwrap();
        let got = delivered(&mut rx);
        let payloads: Vec<_> = got.iter().map(|(_, p)| p.clone()).collect();
        assert_eq!(payloads, ["1", "2", "3"]);
        assert_eq!(got[1].0, ["b"]);
        assert!(s.grace.is_empty(), "the buffer is gone once replayed");
    }

    #[test]
    fn unsent_delivers_go_to_the_grace_buffer_first() {
        let s = state(10);
        let (c, mut old_rx) = conn(&s, "p!");
        s.send("x.p!a", MIN, Bytes::from_static(b"1")).unwrap();
        s.send("x.p!a", MIN, Bytes::from_static(b"2")).unwrap();
        let mut unsent = vec![];
        while let Ok(frame) = old_rx.try_recv() {
            unsent.push(frame);
        }
        s.on_disconnect(&c);
        s.send("x.p!a", MIN, Bytes::from_static(b"3")).unwrap();
        s.keep_unsent("p!", unsent);
        let (_c, mut rx) = conn(&s, "p!");
        let payloads: Vec<_> = delivered(&mut rx).into_iter().map(|(_, p)| p).collect();
        assert_eq!(payloads, ["1", "2", "3"]);
    }

    #[test]
    fn grace_buffer_expires_and_is_bounded() {
        let mut s = state(10);
        s.limits.grace_max_bytes = 4;
        let (c, _rx) = conn(&s, "p!");
        s.on_disconnect(&c);
        for payload in [&b"12"[..], b"34", b"56", b"too large"] {
            s.send("x.p!a", MIN, Bytes::copy_from_slice(payload))
                .unwrap();
        }
        let (c, mut rx) = conn(&s, "p!");
        let payloads: Vec<_> = delivered(&mut rx).into_iter().map(|(_, p)| p).collect();
        assert_eq!(payloads, ["34", "56"], "oldest dropped to fit");

        s.on_disconnect(&c);
        s.sweep_at(Instant::now() + Duration::from_secs(6));
        s.send("x.p!a", MIN, Bytes::from_static(b"late")).unwrap();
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
        assert!(s.recv(&c, 1, "q").is_none());
        assert_eq!(s.sizes(), (1, 1, 0));
        s.on_disconnect(&c);
        assert_eq!(s.sizes(), (0, 0, 0));
    }

    #[test]
    fn cancelled_waiter_is_skipped() {
        let s = state(10);
        let (a, mut rx_a) = conn(&s, "a!");
        let (b, mut rx_b) = conn(&s, "b!");
        assert!(s.recv(&a, 1, "q").is_none());
        assert!(s.recv(&b, 2, "q").is_none());
        s.recv_cancel(&a, 1);
        s.send("q", MIN, Bytes::from_static(b"x")).unwrap();
        assert!(rx_a.try_recv().is_err());
        let frame = decode(&rx_b.try_recv().unwrap()).unwrap();
        assert_eq!(
            frame,
            Frame::RecvResult {
                req_id: 2,
                payload: Bytes::from_static(b"x")
            }
        );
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
        assert_eq!(limits.capacity("a.b"), 5); // first match wins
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
        s.group_add(&a, "g", "y").unwrap(); // a refresh isn't a new member
        assert_eq!(s.group_add(&b, "g", "z"), Err(ErrorCode::LimitExceeded));
        s.group_add(&a, "h", "x").unwrap();
        assert_eq!(s.group_add(&a, "i", "x"), Err(ErrorCode::LimitExceeded));
        s.group_discard(&b, "g", "x"); // discarded by someone else: frees a's slot
        s.group_add(&a, "i", "x").unwrap();
    }

    #[test]
    fn queued_bytes_limit() {
        let s = State::new(Limits {
            max_queued_bytes: 4,
            ..Limits::default()
        });
        s.send("q", MIN, Bytes::from_static(b"123")).unwrap();
        assert_eq!(
            s.send("q", MIN, Bytes::from_static(b"45")),
            Err(ErrorCode::LimitExceeded)
        );
        let (c, _rx) = conn(&s, "c!");
        assert_eq!(s.recv(&c, 1, "q").unwrap(), "123");
        s.send("q", MIN, Bytes::from_static(b"45")).unwrap();
        s.flush().unwrap();
        assert_eq!(s.queued_bytes.load(Ordering::Relaxed), 0);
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
        s.send("q", Duration::ZERO, Bytes::new()).unwrap();
        let (gc, _grx) = conn(&s, "gc!");
        s.group_add(&gc, "g", "q").unwrap();
        assert_eq!(s.sizes(), (1, 1, 1));
        s.sweep();
        assert_eq!(
            s.sizes(),
            (1, 1, 1),
            "TTL 0 lives until the next whole second"
        );
        s.sweep_at(Instant::now() + Duration::from_secs(2));
        assert_eq!(s.sizes(), (1, 0, 0));
    }
}
