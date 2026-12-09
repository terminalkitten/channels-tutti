//! `--persist DIR`: queued messages, group memberships and grace buffers survive a
//! restart.
//!
//! Changes go to an append-only log, written by one thread once a millisecond at most.
//! A message queued and received within the same write never reaches the disk. At
//! startup the broker replays the latest snapshot and the log after it, then writes a
//! new snapshot; while it runs, a snapshot replaces the log once the log outgrows it.
//!
//! Files are a magic and version, then frames: `len u32, crc32 u32` (big endian) and
//! `len` bytes of records. Replay stops at the first torn or corrupt frame.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::{self, File};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;

use crate::config::Fsync;

const WAL_MAGIC: &[u8] = b"TUTTIWAL\x00\x01";
const SNAP_MAGIC: &[u8] = b"TUTTISNP\x00\x01";
const MAGIC_NAME: usize = 8;
const HEADER: usize = 8;
const BATCH_EVERY: Duration = Duration::from_millis(1);
const SYNC_EVERY: Duration = Duration::from_secs(1);
/// Records taken off the queue before a write, so a busy queue still gets written.
const MAX_BATCH: usize = 64 * 1024;
const SNAP_FRAME: usize = 1 << 20;
/// The log never triggers a snapshot below this size.
const MIN_CHECKPOINT: u64 = 64 << 20;

/// A logged change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rec {
    Enq {
        seq: u64,
        expires: u64,
        channel: Box<str>,
        payload: Bytes,
    },
    Pop {
        seq: u64,
    },
    GroupSet {
        expires: u64,
        group: Box<str>,
        channel: Box<str>,
    },
    GroupDel {
        group: Box<str>,
        channel: Box<str>,
    },
    Flush,
    /// A DELIVER kept for an away process, at the front of its buffer or the back.
    GraceAdd {
        front: bool,
        key: Box<str>,
        /// Empty without mTLS.
        peer: Bytes,
        item: GraceItem,
    },
}

/// A DELIVER in a grace buffer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraceItem {
    pub seq: u64,
    pub expires: u64,
    pub local_ids: Vec<Box<str>>,
    pub payload: Bytes,
}

const ENQ: u8 = 1;
const POP: u8 = 2;
const GROUP_SET: u8 = 3;
const GROUP_DEL: u8 = 4;
const FLUSH: u8 = 5;
const GRACE_ADD: u8 = 6;

fn put_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u16).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}

impl Rec {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Rec::Enq {
                seq,
                expires,
                channel,
                payload,
            } => {
                out.push(ENQ);
                out.extend_from_slice(&seq.to_be_bytes());
                out.extend_from_slice(&expires.to_be_bytes());
                put_str(out, channel);
                out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                out.extend_from_slice(payload);
            }
            Rec::Pop { seq } => {
                out.push(POP);
                out.extend_from_slice(&seq.to_be_bytes());
            }
            Rec::GroupSet {
                expires,
                group,
                channel,
            } => {
                out.push(GROUP_SET);
                out.extend_from_slice(&expires.to_be_bytes());
                put_str(out, group);
                put_str(out, channel);
            }
            Rec::GroupDel { group, channel } => {
                out.push(GROUP_DEL);
                put_str(out, group);
                put_str(out, channel);
            }
            Rec::Flush => out.push(FLUSH),
            Rec::GraceAdd {
                front,
                key,
                peer,
                item,
            } => {
                out.push(GRACE_ADD);
                out.push(u8::from(*front));
                out.extend_from_slice(&item.seq.to_be_bytes());
                out.extend_from_slice(&item.expires.to_be_bytes());
                put_str(out, key);
                out.extend_from_slice(&(peer.len() as u32).to_be_bytes());
                out.extend_from_slice(peer);
                out.extend_from_slice(&(item.local_ids.len() as u16).to_be_bytes());
                item.local_ids.iter().for_each(|id| put_str(out, id));
                out.extend_from_slice(&(item.payload.len() as u32).to_be_bytes());
                out.extend_from_slice(&item.payload);
            }
        }
    }

    fn decode(r: &mut Reader<'_>) -> Option<Rec> {
        Some(match r.u8()? {
            ENQ => Rec::Enq {
                seq: r.u64()?,
                expires: r.u64()?,
                channel: r.str()?,
                payload: r.bytes()?,
            },
            POP => Rec::Pop { seq: r.u64()? },
            GROUP_SET => Rec::GroupSet {
                expires: r.u64()?,
                group: r.str()?,
                channel: r.str()?,
            },
            GROUP_DEL => Rec::GroupDel {
                group: r.str()?,
                channel: r.str()?,
            },
            FLUSH => Rec::Flush,
            GRACE_ADD => {
                let front = r.u8()? != 0;
                let (seq, expires, key) = (r.u64()?, r.u64()?, r.str()?);
                let peer = r.bytes()?;
                let n = u16::from_be_bytes(r.array()?);
                let local_ids = (0..n).map(|_| r.str()).collect::<Option<_>>()?;
                Rec::GraceAdd {
                    front,
                    key,
                    peer,
                    item: GraceItem {
                        seq,
                        expires,
                        local_ids,
                        payload: r.bytes()?,
                    },
                }
            }
            _ => return None,
        })
    }
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if self.0.len() < n {
            return None;
        }
        let (head, rest) = self.0.split_at(n);
        self.0 = rest;
        Some(head)
    }

    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        self.take(N)?.try_into().ok()
    }

    fn u8(&mut self) -> Option<u8> {
        Some(self.array::<1>()?[0])
    }

    fn u32(&mut self) -> Option<u32> {
        self.array().map(u32::from_be_bytes)
    }

    fn u64(&mut self) -> Option<u64> {
        self.array().map(u64::from_be_bytes)
    }

    fn bytes(&mut self) -> Option<Bytes> {
        let n = self.u32()? as usize;
        Some(Bytes::copy_from_slice(self.take(n)?))
    }

    fn str(&mut self) -> Option<Box<str>> {
        let n = usize::from(u16::from_be_bytes(self.array()?));
        std::str::from_utf8(self.take(n)?).ok().map(Into::into)
    }
}

/// Appends one frame holding what `body` writes.
fn frame(out: &mut Vec<u8>, body: impl FnOnce(&mut Vec<u8>)) {
    let start = out.len();
    out.extend_from_slice(&[0; HEADER]);
    body(out);
    let len = (out.len() - start - HEADER) as u32;
    let crc = crc32fast::hash(&out[start + HEADER..]);
    out[start..start + 4].copy_from_slice(&len.to_be_bytes());
    out[start + 4..start + HEADER].copy_from_slice(&crc.to_be_bytes());
}

/// Calls `each` with the records of every intact frame in `data`. Returns the bytes
/// after the last intact frame.
fn read_frames(data: &[u8], mut each: impl FnMut(Rec)) -> usize {
    let mut pos = 0;
    let mut recs = Vec::new();
    while let Some(header) = data.get(pos..pos + HEADER) {
        let len = u32::from_be_bytes([header[0], header[1], header[2], header[3]]) as usize;
        let crc = u32::from_be_bytes([header[4], header[5], header[6], header[7]]);
        let Some(body) = data.get(pos + HEADER..pos + HEADER + len) else {
            break;
        };
        if crc32fast::hash(body) != crc {
            break;
        }
        let mut r = Reader(body);
        while !r.0.is_empty() {
            match Rec::decode(&mut r) {
                Some(rec) => recs.push(rec),
                None => return data.len() - pos,
            }
        }
        recs.drain(..).for_each(&mut each);
        pos += HEADER + len;
    }
    data.len() - pos
}

/// What replay rebuilt.
#[derive(Debug, Default)]
pub struct Restored {
    /// Queued messages in send order: `seq → (channel, expires, payload)`.
    pub items: BTreeMap<u64, (Box<str>, u64, Bytes)>,
    /// Group memberships: `(group, channel) → expires`.
    pub members: HashMap<(Box<str>, Box<str>), u64>,
    /// Grace buffers: `key → (peer, items oldest first)`.
    pub grace: HashMap<Box<str>, (Bytes, VecDeque<GraceItem>)>,
    grace_keys: HashMap<u64, Box<str>>,
    next_seq: u64,
}

impl Restored {
    /// Applies `rec`. Every record can be applied again: a snapshot may already hold
    /// changes the log after it repeats.
    fn apply(&mut self, rec: Rec) {
        match rec {
            Rec::Enq {
                seq,
                expires,
                channel,
                payload,
            } => {
                self.next_seq = self.next_seq.max(seq + 1);
                self.items.insert(seq, (channel, expires, payload));
            }
            Rec::Pop { seq } => {
                if self.items.remove(&seq).is_none() {
                    self.pop_grace(seq);
                }
            }
            Rec::GroupSet {
                expires,
                group,
                channel,
            } => {
                self.members.insert((group, channel), expires);
            }
            Rec::GroupDel { group, channel } => {
                self.members.remove(&(group, channel));
            }
            Rec::Flush => {
                self.items.clear();
                self.members.clear();
                self.grace.clear();
                self.grace_keys.clear();
            }
            Rec::GraceAdd {
                front,
                key,
                peer,
                item,
            } => {
                self.next_seq = self.next_seq.max(item.seq + 1);
                if self.grace_keys.contains_key(&item.seq) {
                    return;
                }
                self.grace_keys.insert(item.seq, key.clone());
                let (p, items) = self.grace.entry(key).or_default();
                *p = peer;
                if front {
                    items.push_front(item);
                } else {
                    items.push_back(item);
                }
            }
        }
    }

    fn pop_grace(&mut self, seq: u64) {
        let Some(key) = self.grace_keys.remove(&seq) else {
            return;
        };
        if let Some((_, items)) = self.grace.get_mut(&key) {
            items.retain(|i| i.seq != seq);
            if items.is_empty() {
                self.grace.remove(&key);
            }
        }
    }

    fn drop_expired(&mut self, now_ms: u64) {
        self.items.retain(|_, (_, expires, _)| *expires > now_ms);
        self.members.retain(|_, expires| *expires > now_ms);
        for (_, items) in self.grace.values_mut() {
            items.retain(|i| i.expires > now_ms);
        }
        self.grace.retain(|_, (_, items)| !items.is_empty());
        self.grace_keys = self
            .grace
            .iter()
            .flat_map(|(key, (_, items))| items.iter().map(|i| (i.seq, key.clone())))
            .collect();
    }

    fn records(&self) -> impl Iterator<Item = Rec> + '_ {
        let items = self
            .items
            .iter()
            .map(|(seq, (channel, expires, payload))| Rec::Enq {
                seq: *seq,
                expires: *expires,
                channel: channel.clone(),
                payload: payload.clone(),
            });
        let members = self
            .members
            .iter()
            .map(|((group, channel), expires)| Rec::GroupSet {
                expires: *expires,
                group: group.clone(),
                channel: channel.clone(),
            });
        let grace = self.grace.iter().flat_map(|(key, (peer, items))| {
            items.iter().map(|item| Rec::GraceAdd {
                front: false,
                key: key.clone(),
                peer: peer.clone(),
                item: item.clone(),
            })
        });
        items.chain(members).chain(grace)
    }
}

pub fn unix_ms_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// The `Instant` of a logged expiry, `None` once it has passed.
pub fn deadline(expires_ms: u64, now_ms: u64, now: Instant) -> Option<Instant> {
    let left = expires_ms.checked_sub(now_ms).filter(|ms| *ms > 0)?;
    Some(now + Duration::from_millis(left))
}

#[derive(Default)]
pub struct Stats {
    /// Payload bytes waiting for the writer.
    pub pending: AtomicUsize,
    pub segment_bytes: AtomicU64,
    pub bytes_written: AtomicU64,
    pub elided: AtomicU64,
    pub rejected: AtomicU64,
    pub snapshots: AtomicU64,
    pub write_errors: AtomicU64,
}

enum Msg {
    Rec(Rec),
    /// Start a new segment and reply with its index.
    Rotate(mpsc::SyncSender<u64>),
    Close,
}

/// The log of a persistent broker.
pub struct Log {
    tx: mpsc::Sender<Msg>,
    seq: AtomicU64,
    /// An `Instant` and the Unix time in milliseconds at that instant.
    clock: (Instant, u64),
    max_pending: usize,
    dir: PathBuf,
    pub stats: Arc<Stats>,
    checkpointing: AtomicBool,
    writer: Mutex<Option<JoinHandle<()>>>,
    _lock: File,
}

fn wal_path(dir: &Path, index: u64) -> PathBuf {
    dir.join(format!("wal-{index:016}.log"))
}

fn snap_path(dir: &Path, index: u64) -> PathBuf {
    dir.join(format!("snap-{index:016}.snap"))
}

/// The indexes of the log segments and snapshots in `dir`, ascending.
fn list(dir: &Path) -> io::Result<(Vec<u64>, Vec<u64>)> {
    let (mut wals, mut snaps) = (Vec::new(), Vec::new());
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name();
        let Some(name) = name.to_str() else { continue };
        let index = |prefix: &str, suffix: &str| {
            name.strip_prefix(prefix)?
                .strip_suffix(suffix)?
                .parse::<u64>()
                .ok()
        };
        if let Some(i) = index("wal-", ".log") {
            wals.push(i);
        } else if let Some(i) = index("snap-", ".snap") {
            snaps.push(i);
        }
    }
    wals.sort_unstable();
    snaps.sort_unstable();
    Ok((wals, snaps))
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

/// Replays one file into `restored`. Returns the bytes skipped after a torn or corrupt
/// frame.
fn replay(path: &Path, magic: &[u8], restored: &mut Restored) -> io::Result<u64> {
    let data = fs::read(path)?;
    if !data.starts_with(magic) {
        if data.len() >= magic.len() && data[..MAGIC_NAME] == magic[..MAGIC_NAME] {
            return Err(io::Error::other(format!(
                "{}: written by a newer tutti-broker",
                path.display()
            )));
        }
        return Ok(data.len() as u64);
    }
    Ok(read_frames(&data[magic.len()..], |rec| restored.apply(rec)) as u64)
}

fn write_snapshot(dir: &Path, index: u64, records: impl Iterator<Item = Rec>) -> io::Result<()> {
    let path = snap_path(dir, index);
    let tmp = path.with_extension("tmp");
    let mut file = File::create(&tmp)?;
    let mut buf = SNAP_MAGIC.to_vec();
    let mut records = records.peekable();
    while records.peek().is_some() {
        frame(&mut buf, |out| {
            let start = out.len();
            while out.len() - start < SNAP_FRAME {
                let Some(rec) = records.next() else { break };
                rec.encode(out);
            }
        });
        file.write_all(&buf)?;
        buf.clear();
    }
    file.write_all(&buf)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&tmp, &path)?;
    sync_dir(dir)
}

fn create_segment(dir: &Path, index: u64) -> io::Result<File> {
    let mut file = File::options()
        .write(true)
        .create_new(true)
        .open(wal_path(dir, index))?;
    file.write_all(WAL_MAGIC)?;
    file.sync_data()?;
    sync_dir(dir)?;
    Ok(file)
}

/// Removes segments and snapshots older than `index`, and unfinished snapshots.
fn remove_before(dir: &Path, index: u64) {
    let Ok((wals, snaps)) = list(dir) else { return };
    let old = wals
        .iter()
        .filter(|i| **i < index)
        .map(|i| wal_path(dir, *i))
        .chain(
            snaps
                .iter()
                .filter(|i| **i < index)
                .map(|i| snap_path(dir, *i)),
        );
    for path in old {
        if let Err(e) = fs::remove_file(&path) {
            tracing::warn!(path = %path.display(), error = %e, "persist: can't remove old file");
        }
    }
}

fn create_dir(dir: &Path) -> io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(dir)
}

impl Log {
    /// Locks `dir`, replays it, and starts a new snapshot and segment.
    pub fn open(dir: &Path, fsync: Fsync, max_pending: usize) -> io::Result<(Log, Restored)> {
        create_dir(dir)?;
        let lock = File::create(dir.join("lock"))?;
        if lock.try_lock().is_err() {
            return Err(io::Error::other(format!(
                "{} is in use by another broker",
                dir.display()
            )));
        }
        let (wals, snaps) = list(dir)?;
        let base = snaps.last().copied();
        let mut restored = Restored::default();
        let mut files = Vec::new();
        if let Some(s) = base {
            files.push((snap_path(dir, s), SNAP_MAGIC));
        }
        for w in wals.iter().filter(|w| base.is_none_or(|s| **w >= s)) {
            files.push((wal_path(dir, *w), WAL_MAGIC));
        }
        let mut skipped = 0;
        for (path, magic) in &files {
            if skipped > 0 {
                skipped += fs::metadata(path)?.len();
                continue;
            }
            skipped = replay(path, magic, &mut restored)?;
            if skipped > 0 {
                tracing::warn!(path = %path.display(), "persist: torn or corrupt frame");
            }
        }
        if skipped > 0 {
            tracing::warn!(
                bytes = skipped,
                "persist: skipped everything after a torn or corrupt frame"
            );
        }
        restored.drop_expired(unix_ms_now());
        let index = wals.iter().chain(&snaps).max().map_or(1, |i| i + 1);
        write_snapshot(dir, index, restored.records())?;
        let file = create_segment(dir, index)?;
        remove_before(dir, index);

        let stats = Arc::new(Stats::default());
        let (tx, rx) = mpsc::channel();
        let writer = Writer {
            rx,
            file,
            len: WAL_MAGIC.len() as u64,
            index,
            dir: dir.to_owned(),
            fsync,
            stats: stats.clone(),
            buf: Vec::new(),
            batch: Vec::new(),
            dead: Vec::new(),
            enq_at: HashMap::new(),
            dirty: false,
            last_sync: Instant::now(),
        };
        let writer = thread::Builder::new()
            .name("tutti-persist".into())
            .spawn(move || writer.run())?;
        let log = Log {
            tx,
            seq: AtomicU64::new(restored.next_seq.max(1)),
            clock: (Instant::now(), unix_ms_now()),
            max_pending,
            dir: dir.to_owned(),
            stats,
            checkpointing: AtomicBool::new(false),
            writer: Mutex::new(Some(writer)),
            _lock: lock,
        };
        Ok((log, restored))
    }

    pub fn unix_ms(&self, at: Instant) -> u64 {
        self.clock.1 + at.saturating_duration_since(self.clock.0).as_millis() as u64
    }

    fn send(&self, rec: Rec) {
        let _ = self.tx.send(Msg::Rec(rec));
    }

    /// Logs a message being queued and returns its seq. `None` when the writer is too
    /// far behind: the message must not be queued.
    pub fn enq(&self, channel: &str, expires: Instant, payload: &Bytes) -> Option<u64> {
        let len = payload.len();
        if self.stats.pending.fetch_add(len, Ordering::Relaxed) + len > self.max_pending {
            self.stats.pending.fetch_sub(len, Ordering::Relaxed);
            crate::metrics::inc(&self.stats.rejected);
            return None;
        }
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        self.send(Rec::Enq {
            seq,
            expires: self.unix_ms(expires),
            channel: channel.into(),
            payload: payload.clone(),
        });
        Some(seq)
    }

    /// Logs a DELIVER kept for `key` and returns its seq. Never refused: grace buffers
    /// are bounded already.
    pub fn grace_add<S: AsRef<str>>(
        &self,
        front: bool,
        key: &str,
        peer: &[u8],
        expires: Instant,
        local_ids: &[S],
        payload: &Bytes,
    ) -> u64 {
        self.stats
            .pending
            .fetch_add(payload.len(), Ordering::Relaxed);
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        self.send(Rec::GraceAdd {
            front,
            key: key.into(),
            peer: Bytes::copy_from_slice(peer),
            item: GraceItem {
                seq,
                expires: self.unix_ms(expires),
                local_ids: local_ids.iter().map(|id| id.as_ref().into()).collect(),
                payload: payload.clone(),
            },
        });
        seq
    }

    pub fn pop(&self, seq: u64) {
        self.send(Rec::Pop { seq });
    }

    pub fn group_set(&self, group: &str, channel: &str, expires: Instant) {
        self.send(Rec::GroupSet {
            expires: self.unix_ms(expires),
            group: group.into(),
            channel: channel.into(),
        });
    }

    pub fn group_del(&self, group: &str, channel: &str) {
        self.send(Rec::GroupDel {
            group: group.into(),
            channel: channel.into(),
        });
    }

    pub fn flush(&self) {
        self.send(Rec::Flush);
    }

    /// True when the log has outgrown the `live_bytes` a snapshot would hold, and no
    /// snapshot is running. The caller then runs [`Log::checkpoint`].
    pub fn checkpoint_due(&self, live_bytes: usize) -> bool {
        let size = self.stats.segment_bytes.load(Ordering::Relaxed);
        size > MIN_CHECKPOINT.max(2 * live_bytes as u64)
            && !self.checkpointing.swap(true, Ordering::AcqRel)
    }

    /// Starts a new segment, snapshots what `records` returns (read after the switch),
    /// and removes the files the snapshot replaces. Blocks.
    pub fn checkpoint(&self, records: impl FnOnce() -> Vec<Rec>) -> io::Result<()> {
        let result = (|| {
            let (tx, rx) = mpsc::sync_channel(1);
            let closed = || io::Error::other("log closed");
            self.tx.send(Msg::Rotate(tx)).map_err(|_| closed())?;
            let index = rx.recv().map_err(|_| closed())?;
            write_snapshot(&self.dir, index, records().into_iter())?;
            remove_before(&self.dir, index);
            crate::metrics::inc(&self.stats.snapshots);
            Ok(())
        })();
        self.checkpointing.store(false, Ordering::Release);
        result
    }

    /// Writes and fsyncs what's queued, then stops the writer.
    pub fn close(&self) {
        let _ = self.tx.send(Msg::Close);
        let writer = self
            .writer
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(writer) = writer {
            let _ = writer.join();
        }
    }
}

impl Drop for Log {
    fn drop(&mut self) {
        self.close();
    }
}

struct Writer {
    rx: mpsc::Receiver<Msg>,
    file: File,
    /// Bytes of `file` known good: a failed write is cut back to it.
    len: u64,
    index: u64,
    dir: PathBuf,
    fsync: Fsync,
    stats: Arc<Stats>,
    buf: Vec<u8>,
    batch: Vec<Rec>,
    dead: Vec<bool>,
    enq_at: HashMap<u64, usize>,
    dirty: bool,
    last_sync: Instant,
}

impl Writer {
    fn run(mut self) {
        loop {
            let timeout = if self.dirty && self.fsync == Fsync::Everysec {
                SYNC_EVERY.saturating_sub(self.last_sync.elapsed())
            } else {
                Duration::from_secs(3600)
            };
            match self.rx.recv_timeout(timeout) {
                Ok(msg) => {
                    // Gather a millisecond of records: one write, and any message received
                    // meanwhile is never written.
                    if matches!(msg, Msg::Rec(_)) {
                        thread::sleep(BATCH_EVERY);
                    }
                    let mut next = Some(msg);
                    let mut taken = 0;
                    while let Some(msg) = next
                        .take()
                        .or_else(|| (taken < MAX_BATCH).then(|| self.rx.try_recv().ok())?)
                    {
                        taken += 1;
                        match msg {
                            Msg::Rec(rec) => self.batch.push(rec),
                            Msg::Rotate(reply) => {
                                self.write_batch();
                                self.sync();
                                match self.rotate() {
                                    Ok(index) => {
                                        let _ = reply.send(index);
                                    }
                                    Err(e) => {
                                        tracing::error!(error = %e, "persist: can't start a new segment");
                                    }
                                }
                            }
                            Msg::Close => return self.finish(),
                        }
                    }
                    self.write_batch();
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return self.finish(),
            }
            if self.dirty && self.fsync == Fsync::Everysec && self.last_sync.elapsed() >= SYNC_EVERY
            {
                self.sync();
            }
        }
    }

    fn finish(mut self) {
        self.write_batch();
        self.sync();
    }

    /// Marks each `Enq` whose `Pop` is in the same batch, and that `Pop`.
    fn elide(&mut self) {
        self.dead.clear();
        self.dead.resize(self.batch.len(), false);
        self.enq_at.clear();
        let mut n = 0;
        for (i, rec) in self.batch.iter().enumerate() {
            match rec {
                Rec::Enq { seq, .. }
                | Rec::GraceAdd {
                    item: GraceItem { seq, .. },
                    ..
                } => {
                    self.enq_at.insert(*seq, i);
                }
                Rec::Pop { seq } => {
                    if let Some(j) = self.enq_at.remove(seq) {
                        self.dead[i] = true;
                        self.dead[j] = true;
                        n += 2;
                    }
                }
                _ => {}
            }
        }
        self.stats.elided.fetch_add(n, Ordering::Relaxed);
    }

    fn write_batch(&mut self) {
        if self.batch.is_empty() {
            return;
        }
        self.elide();
        self.buf.clear();
        let mut freed = 0;
        let mut live = false;
        let (batch, dead) = (&self.batch, &self.dead);
        frame(&mut self.buf, |out| {
            for (rec, dead) in batch.iter().zip(dead) {
                match rec {
                    Rec::Enq { payload, .. } => freed += payload.len(),
                    Rec::GraceAdd { item, .. } => freed += item.payload.len(),
                    _ => {}
                }
                if !dead {
                    rec.encode(out);
                    live = true;
                }
            }
        });
        self.batch.clear();
        if live {
            match self.file.write_all(&self.buf) {
                Ok(()) => {
                    let n = self.buf.len() as u64;
                    self.len += n;
                    self.dirty = true;
                    self.stats.bytes_written.fetch_add(n, Ordering::Relaxed);
                    self.stats.segment_bytes.fetch_add(n, Ordering::Relaxed);
                }
                Err(e) => {
                    let total = crate::metrics::inc_sampled(&self.stats.write_errors);
                    if let Some(total) = total {
                        tracing::error!(error = %e, errors_total = total, "persist: write failed");
                    }
                    // Cut a partial frame off, so replay reads past this point.
                    let len = self.len;
                    let _ = self.file.set_len(len);
                    let _ = self.file.seek(SeekFrom::Start(len));
                }
            }
        }
        self.stats.pending.fetch_sub(freed, Ordering::Relaxed);
    }

    fn sync(&mut self) {
        if self.dirty {
            if let Err(e) = self.file.sync_data() {
                tracing::error!(error = %e, "persist: fsync failed");
            }
            self.dirty = false;
        }
        self.last_sync = Instant::now();
    }

    fn rotate(&mut self) -> io::Result<u64> {
        let index = self.index + 1;
        self.file = create_segment(&self.dir, index)?;
        self.index = index;
        self.len = WAL_MAGIC.len() as u64;
        self.stats.segment_bytes.store(0, Ordering::Relaxed);
        Ok(index)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn enq(seq: u64, channel: &str, payload: &'static [u8]) -> Rec {
        Rec::Enq {
            seq,
            expires: u64::MAX,
            channel: channel.into(),
            payload: Bytes::from_static(payload),
        }
    }

    fn grace_add(seq: u64, key: &str, peer: &'static [u8]) -> Rec {
        Rec::GraceAdd {
            front: seq.is_multiple_of(2),
            key: key.into(),
            peer: Bytes::from_static(peer),
            item: GraceItem {
                seq,
                expires: u64::MAX,
                local_ids: vec!["a".into(), "b".into()],
                payload: Bytes::from_static(b"x"),
            },
        }
    }

    fn open(dir: &Path) -> (Log, Restored) {
        Log::open(dir, Fsync::Everysec, 1 << 20).unwrap()
    }

    fn far() -> Instant {
        Instant::now() + Duration::from_secs(3600)
    }

    fn wal(dir: &Path) -> PathBuf {
        let (wals, _) = list(dir).unwrap();
        wal_path(dir, *wals.last().unwrap())
    }

    #[test]
    fn records_round_trip() {
        let recs = [
            enq(7, "a", b"\x81\xa4type\xa1x"),
            Rec::Pop { seq: 7 },
            Rec::GroupSet {
                expires: 42,
                group: "g".into(),
                channel: "p!x".into(),
            },
            Rec::GroupDel {
                group: "g".into(),
                channel: "p!x".into(),
            },
            Rec::Flush,
            grace_add(9, "p!", b"\x00\x00\x00\x02caalice"),
            grace_add(10, "q!", b""),
        ];
        let mut buf = Vec::new();
        frame(&mut buf, |out| recs.iter().for_each(|r| r.encode(out)));
        let mut back = Vec::new();
        assert_eq!(read_frames(&buf, |r| back.push(r)), 0);
        assert_eq!(back, recs);
    }

    #[test]
    fn restores_what_is_still_queued() {
        let dir = tempfile::tempdir().unwrap();
        let (log, _) = open(dir.path());
        let a = log.enq("a", far(), &Bytes::from_static(b"1")).unwrap();
        let b = log.enq("a", far(), &Bytes::from_static(b"2")).unwrap();
        log.pop(a);
        log.group_set("g", "a", far());
        log.group_set("g", "b", far());
        log.group_del("g", "b");
        log.close();
        drop(log);

        let (log, restored) = open(dir.path());
        assert_eq!(restored.items.keys().copied().collect::<Vec<_>>(), [b]);
        assert_eq!(restored.items[&b].2, Bytes::from_static(b"2"));
        assert_eq!(restored.members.len(), 1);
        assert!(restored.members.contains_key(&("g".into(), "a".into())));
        assert!(log.enq("a", far(), &Bytes::new()).unwrap() > b);
    }

    #[test]
    fn a_message_received_in_the_same_batch_is_never_written() {
        let dir = tempfile::tempdir().unwrap();
        let (log, _) = open(dir.path());
        let before = fs::metadata(wal(dir.path())).unwrap().len();
        let seq = log.enq("a", far(), &Bytes::from(vec![0; 4096])).unwrap();
        log.pop(seq);
        log.close();
        assert_eq!(log.stats.elided.load(Ordering::Relaxed), 2);
        assert_eq!(fs::metadata(wal(dir.path())).unwrap().len(), before);
        assert_eq!(log.stats.pending.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn expired_entries_are_not_restored() {
        let dir = tempfile::tempdir().unwrap();
        let (log, _) = open(dir.path());
        log.enq("a", Instant::now(), &Bytes::new()).unwrap();
        log.group_set("g", "a", Instant::now());
        log.close();
        drop(log);
        let (_, restored) = open(dir.path());
        assert!(restored.items.is_empty() && restored.members.is_empty());
    }

    #[test]
    fn a_second_broker_cant_open_the_same_directory() {
        let dir = tempfile::tempdir().unwrap();
        let _first = open(dir.path());
        let err = Log::open(dir.path(), Fsync::No, 1).err().unwrap();
        assert!(err.to_string().contains("in use"), "{err}");
    }

    #[test]
    fn writes_beyond_max_pending_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let (log, _) = Log::open(dir.path(), Fsync::No, 10).unwrap();
        assert!(log.enq("a", far(), &Bytes::from(vec![0; 11])).is_none());
        assert_eq!(log.stats.rejected.load(Ordering::Relaxed), 1);
        assert!(log.enq("a", far(), &Bytes::from(vec![0; 10])).is_some());
    }

    #[test]
    fn a_checkpoint_replaces_older_files() {
        let dir = tempfile::tempdir().unwrap();
        let (log, _) = open(dir.path());
        let seq = log.enq("a", far(), &Bytes::from_static(b"kept")).unwrap();
        log.checkpoint(|| vec![enq(seq, "a", b"kept")]).unwrap();
        let later = log.enq("a", far(), &Bytes::from_static(b"later")).unwrap();
        log.close();
        drop(log);
        let (wals, snaps) = list(dir.path()).unwrap();
        assert_eq!((wals.len(), snaps.len()), (1, 1));
        assert_eq!(wals, snaps);
        let (_, restored) = open(dir.path());
        assert_eq!(
            restored.items.keys().copied().collect::<Vec<_>>(),
            [seq, later]
        );
    }

    #[test]
    fn a_newer_format_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        drop(open(dir.path()));
        let path = wal(dir.path());
        let mut data = fs::read(&path).unwrap();
        data[MAGIC_NAME + 1] = 9;
        fs::write(&path, data).unwrap();
        let err = Log::open(dir.path(), Fsync::No, 1).err().unwrap();
        assert!(err.to_string().contains("newer"), "{err}");
    }

    fn rec() -> impl Strategy<Value = Rec> {
        let name = "[a-c]";
        prop_oneof![
            (0..20u64, name, proptest::collection::vec(any::<u8>(), 0..8)).prop_map(
                |(seq, channel, payload)| Rec::Enq {
                    seq,
                    expires: u64::MAX,
                    channel: channel.into(),
                    payload: payload.into(),
                }
            ),
            (0..40u64).prop_map(|seq| Rec::Pop { seq }),
            (20..40u64, "[pq]!").prop_map(|(seq, key)| grace_add(seq, &key, b"")),
            (name, name).prop_map(|(g, c)| Rec::GroupSet {
                expires: u64::MAX,
                group: g.into(),
                channel: c.into(),
            }),
            (name, name).prop_map(|(g, c)| Rec::GroupDel {
                group: g.into(),
                channel: c.into(),
            }),
            Just(Rec::Flush),
        ]
    }

    type Model = (
        Vec<(u64, Box<str>, Bytes)>,
        Vec<(Box<str>, Box<str>)>,
        Vec<(Box<str>, Vec<u64>)>,
    );

    fn state(r: &Restored) -> Model {
        let items = r
            .items
            .iter()
            .map(|(s, (c, _, p))| (*s, c.clone(), p.clone()))
            .collect();
        let mut members: Vec<_> = r.members.keys().cloned().collect();
        members.sort();
        let mut grace: Vec<_> = r
            .grace
            .iter()
            .map(|(k, (_, items))| (k.clone(), items.iter().map(|i| i.seq).collect()))
            .collect();
        grace.sort();
        (items, members, grace)
    }

    proptest! {
        /// Cut at any byte, a log replays to the state after some whole number of frames.
        #[test]
        fn a_torn_log_replays_a_prefix(
            frames in proptest::collection::vec(proptest::collection::vec(rec(), 1..4), 1..6),
            cut in any::<prop::sample::Index>(),
        ) {
            let mut data = Vec::new();
            let mut prefixes = vec![state(&Restored::default())];
            let mut model = Restored::default();
            for recs in &frames {
                frame(&mut data, |out| recs.iter().for_each(|r| r.encode(out)));
                recs.iter().cloned().for_each(|r| model.apply(r));
                prefixes.push(state(&model));
            }
            let cut = cut.index(data.len() + 1);
            let mut restored = Restored::default();
            let skipped = read_frames(&data[..cut], |r| restored.apply(r));
            prop_assert!(skipped <= cut);
            prop_assert!(prefixes.contains(&state(&restored)));
            if cut == data.len() {
                prop_assert_eq!(state(&restored), state(&model));
            }
        }

        /// A flipped byte loses that frame and everything after it, nothing before.
        #[test]
        fn a_corrupt_frame_stops_replay(
            frames in proptest::collection::vec(proptest::collection::vec(rec(), 1..4), 2..6),
            at in any::<prop::sample::Index>(),
        ) {
            let mut data = Vec::new();
            let mut ends = Vec::new();
            for recs in &frames {
                frame(&mut data, |out| recs.iter().for_each(|r| r.encode(out)));
                ends.push(data.len());
            }
            let at = at.index(data.len());
            data[at] ^= 0x55;
            let first_bad = ends.iter().position(|end| at < *end).unwrap();
            let mut model = Restored::default();
            frames[..first_bad].iter().flatten().cloned().for_each(|r| model.apply(r));
            let mut restored = Restored::default();
            read_frames(&data, |r| restored.apply(r));
            prop_assert_eq!(state(&restored), state(&model));
        }
    }
}
