//! Broker state: connected processes, normal-channel queues with their waiters, groups.
//!
//! Lock order: a `channels` or `groups` shard first, then a connection's `recv_waits`
//! mutex. Never the other way round, and never hold a guard across an `.await`.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use bytes::Bytes;
use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use tokio::sync::mpsc;
use tutti_protocol::names::split_specific;
use tutti_protocol::{encode, ErrorCode, Frame};

#[derive(Debug, Clone)]
pub struct Limits {
    pub default_capacity: usize,
    /// `(glob, capacity)` overrides; first match wins.
    pub capacities: Vec<(String, usize)>,
    pub group_expiry: Duration,
    pub flush_enabled: bool,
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

    fn pop_live(&mut self, now: Instant) -> Option<Bytes> {
        while let Some((expires, payload)) = self.items.pop_front() {
            if expires > now {
                return Some(payload);
            }
        }
        None
    }
}

pub struct State {
    limits: Limits,
    next_conn_id: AtomicU64,
    procs: DashMap<String, Arc<Conn>>,
    channels: DashMap<String, Channel>,
    groups: DashMap<String, HashMap<String, Instant>>,
    pub dropped_slow_consumer: AtomicU64,
}

impl State {
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            next_conn_id: AtomicU64::new(1),
            procs: DashMap::new(),
            channels: DashMap::new(),
            groups: DashMap::new(),
            dropped_slow_consumer: AtomicU64::new(0),
        }
    }

    /// Registers a process. `None` if its key is already connected.
    pub fn register(&self, proc_key: String, tx: mpsc::Sender<Bytes>) -> Option<Arc<Conn>> {
        match self.procs.entry(proc_key) {
            Entry::Occupied(_) => None,
            Entry::Vacant(slot) => {
                let conn = Arc::new(Conn {
                    id: self.next_conn_id.fetch_add(1, Ordering::Relaxed),
                    proc_key: slot.key().clone(),
                    tx,
                    recv_waits: Mutex::new(HashMap::new()),
                });
                slot.insert(conn.clone());
                Some(conn)
            }
        }
    }

    /// Forgets a connection and its waiters. Group memberships stay until they expire,
    /// so a process reconnecting with the same key keeps its groups.
    pub fn on_disconnect(&self, conn: &Conn) {
        self.procs.remove_if(&conn.proc_key, |_, c| c.id == conn.id);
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
                self.deliver(proc_key, vec![local_id.to_owned()], payload);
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
            self.dropped_slow_consumer.fetch_add(1, Ordering::Relaxed);
        }
        let capacity = self.limits.capacity(channel);
        if ch.items.len() >= capacity {
            // Expired items still count until removed; drop them before refusing.
            ch.items.retain(|(expires, _)| *expires > now);
            if ch.items.len() >= capacity {
                return Err(ErrorCode::ChannelFull);
            }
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
        if let Some(payload) = ch.pop_live(Instant::now()) {
            return Some(payload);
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

    pub fn group_add(&self, group: &str, channel: &str) {
        let expires = tutti_protocol::expiry_deadline(self.limits.group_expiry);
        self.groups
            .entry(group.to_owned())
            .or_default()
            .insert(channel.to_owned(), expires);
    }

    pub fn group_discard(&self, group: &str, channel: &str) {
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
            self.deliver(&proc_key, local_ids, payload.clone());
        }
        for channel in normal {
            // channels_redis ignores full channels in group_send too.
            let _ = self.send_normal(&channel, ttl, payload.clone());
        }
    }

    /// DELIVER to a process. Dropped if it isn't connected (the grace buffer is Phase 4)
    /// or its outbound queue is full.
    fn deliver(&self, proc_key: &str, local_ids: Vec<String>, payload: Bytes) {
        let Some(conn) = self.procs.get(proc_key).map(|c| c.clone()) else {
            return;
        };
        // ponytail: encodes (copies) the payload once per process; write header and
        // payload as separate Bytes if profiling shows it (Phase 6).
        if !conn.push(|| encode(&Frame::Deliver { local_ids, payload })) {
            let n = self.dropped_slow_consumer.fetch_add(1, Ordering::Relaxed);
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
            ch.items.retain(|(expires, _)| *expires > now);
            !ch.is_idle()
        });
        self.groups.retain(|_, members| {
            members.retain(|_, expires| *expires > now);
            !members.is_empty()
        });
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
        };
        assert_eq!(limits.capacity("a.b"), 5); // first match wins
        assert_eq!(limits.capacity("c"), 1);
    }

    #[test]
    fn sweep_drops_expired() {
        let s = State::new(Limits {
            default_capacity: 10,
            capacities: vec![],
            group_expiry: Duration::ZERO,
            flush_enabled: true,
        });
        s.send("q", Duration::ZERO, Bytes::new()).unwrap();
        s.group_add("g", "q");
        assert_eq!(s.sizes(), (0, 1, 1));
        s.sweep();
        assert_eq!(
            s.sizes(),
            (0, 1, 1),
            "TTL 0 lives until the next whole second"
        );
        s.sweep_at(Instant::now() + Duration::from_secs(2));
        assert_eq!(s.sizes(), (0, 0, 0));
    }
}
