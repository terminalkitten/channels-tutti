use std::collections::{BTreeMap, HashMap};
use std::future::Future;
#[cfg(unix)]
use std::io::{Read, Write};
#[cfg(unix)]
use std::os::fd::AsRawFd;
#[cfg(unix)]
use std::os::unix::net::UnixStream;
use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::FutureExt;
use pyo3::exceptions::{PyConnectionError, PyRuntimeError, PyTypeError, PyValueError};
use pyo3::intern;
use pyo3::panic::PanicException;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyDict, PyString, PyWeakrefMethods, PyWeakrefReference};
use tutti_protocol::names::{
    is_valid_wire_channel as is_valid_channel, is_valid_wire_group as is_valid_group,
};
use tutti_protocol::ErrorCode;

use crate::client::{self, Error};
use crate::convert;
use crate::runtime::{self, PerProcess};

#[pyclass(module = "channels_tutti.core", frozen)]
pub struct Client {
    cfg: client::Config,
    core: PerProcess<Arc<client::Client>>,
}

impl Client {
    fn core(&self) -> PyResult<Arc<client::Client>> {
        self.core.get_or_try_init(|| {
            let _in_runtime = runtime_handle()?.enter();
            Ok(client::Client::start(self.cfg.clone()))
        })
    }
}

fn runtime_handle() -> PyResult<tokio::runtime::Handle> {
    runtime::try_handle()
        .map_err(|e| PyRuntimeError::new_err(format!("can't start the tokio runtime: {e}")))
}

fn encode_message(message: &Bound<'_, PyAny>) -> PyResult<Bytes> {
    if !message.is_instance_of::<PyDict>() {
        return Err(PyTypeError::new_err("message must be a dict"));
    }
    Ok(Bytes::from(convert::encode(message)?))
}

pyo3::import_exception!(channels.exceptions, ChannelFull);

// Lazy: builds the exception only once it's raised, with the GIL.
fn to_py(err: Error) -> PyErr {
    match err {
        Error::Connection(msg) => PyConnectionError::new_err(msg),
        Error::Broker(ErrorCode::ChannelFull, msg) => ChannelFull::new_err(msg),
        Error::Broker(ErrorCode::InvalidName, msg) => PyValueError::new_err(msg),
        Error::Broker(code, msg) => {
            PyRuntimeError::new_err(format!("broker error {code:?}: {msg}"))
        }
    }
}

/// What a call's future resolves to.
enum Value {
    None,
    Str(String),
    /// A received message: put back on its channel if it never lands.
    Message {
        core: Arc<client::Client>,
        channel: String,
        payload: Bytes,
    },
}

/// A call's result on its way to its future.
struct Landing {
    // Weak: a call waiting on a closed loop mustn't keep the loop alive.
    future: Py<PyWeakrefReference>,
    result: Option<PyResult<Value>>,
}

impl Landing {
    fn land(&mut self, py: Python<'_>) -> PyResult<()> {
        let Some(future) = self.future.bind(py).upgrade() else {
            return Ok(());
        };
        // Cancelled (or `done()` raised): keep the result, so dropping puts it back.
        if future.call_method0(intern!(py, "done"))?.is_truthy()? {
            return Ok(());
        }
        let Some(result) = self.result.take() else {
            return Ok(());
        };
        let value = result.and_then(|value| match value {
            Value::None => Ok(py.None().into_bound(py)),
            Value::Str(s) => Ok(PyString::new(py, &s).into_any()),
            Value::Message { payload, .. } => convert::decode(py, &payload),
        });
        match value {
            Ok(value) => future.call_method1(intern!(py, "set_result"), (value,))?,
            Err(e) => future.call_method1(intern!(py, "set_exception"), (e.into_value(py),))?,
        };
        Ok(())
    }
}

impl Drop for Landing {
    fn drop(&mut self) {
        if let Some(Ok(Value::Message {
            core,
            channel,
            payload,
        })) = self.result.take()
        {
            core.put_back(&channel, payload);
        }
    }
}

fn land_all(py: Python<'_>, landings: Vec<Landing>) -> PyResult<()> {
    let mut first_err = None;
    for mut landing in landings {
        if let Err(e) = landing.land(py) {
            first_err.get_or_insert(e);
        }
    }
    first_err.map_or(Ok(()), Err)
}

/// Lands call results on one loop in batches. The first result of a batch wakes the
/// loop with a byte on a socketpair it watches, so runtime threads never take the GIL.
struct Lander {
    event_loop: LoopRef,
    queue: Mutex<LanderQueue>,
}

#[derive(Default)]
struct LanderQueue {
    landings: Vec<Landing>,
    scheduled: bool,
    /// When the loop was woken for the batch it hasn't taken yet.
    woken_at: Option<Instant>,
    closed: bool,
    // None without add_reader (Windows' proactor): a Drain via call_soon_threadsafe.
    #[cfg(unix)]
    wake: Option<Wake>,
}

#[cfg(unix)]
struct Wake {
    rx: UnixStream,
    tx: UnixStream,
}

enum LoopRef {
    // Its callback closes the lander when the loop is collected.
    Weak(Py<PyWeakrefReference>),
    // A loop type without weakref support: cleaned up once it's seen closed.
    Strong(Py<PyAny>),
}

impl LoopRef {
    fn get<'py>(&self, py: Python<'py>) -> Option<Bound<'py, PyAny>> {
        match self {
            Self::Weak(r) => r.bind(py).upgrade(),
            Self::Strong(l) => Some(l.bind(py).clone()),
        }
    }
}

impl Lander {
    fn lock(&self) -> std::sync::MutexGuard<'_, LanderQueue> {
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn push(self: &Arc<Self>, landing: Landing) {
        {
            let mut q = self.lock();
            if q.closed {
                drop(q);
                return; // Dropping `landing` puts it back.
            }
            q.landings.push(landing);
            if std::mem::replace(&mut q.scheduled, true) {
                return;
            }
            q.woken_at = Some(Instant::now());
            #[cfg(unix)]
            if let Some(wake) = &q.wake {
                match (&wake.tx).write(&[0]) {
                    Ok(_) => return,
                    // Buffer full: unread wake bytes are already pending.
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => return,
                    Err(_) => {}
                }
            }
        }
        Python::attach(|py| {
            let drain = Drain {
                lander: self.clone(),
                ran: AtomicBool::new(false),
            };
            // On error the loop is closed, and dropping `drain` puts the batch back.
            if let Some(event_loop) = self.event_loop.get(py) {
                let _ = event_loop.call_method1(intern!(py, "call_soon_threadsafe"), (drain,));
            }
        });
    }

    /// Takes the batch and lets the next result wake the loop again.
    fn take(&self) -> Vec<Landing> {
        let mut q = self.lock();
        #[cfg(unix)]
        if let Some(wake) = &q.wake {
            let mut buf = [0; 64];
            while matches!((&wake.rx).read(&mut buf), Ok(n) if n > 0) {}
        }
        q.scheduled = false;
        q.woken_at = None;
        std::mem::take(&mut q.landings)
    }

    /// The loop is gone or closed: puts queued and later results back.
    fn close(&self) {
        let landings = {
            let mut q = self.lock();
            q.closed = true;
            #[cfg(unix)]
            {
                q.wake = None;
            }
            std::mem::take(&mut q.landings)
        };
        drop(landings);
    }
}

const LANDER_STALE: Duration = Duration::from_secs(1);

// Keyed by loop address: an entry leaves when its loop is collected, before reuse.
static LANDERS: Mutex<BTreeMap<usize, Arc<Lander>>> = Mutex::new(BTreeMap::new());

fn landers() -> std::sync::MutexGuard<'static, BTreeMap<usize, Arc<Lander>>> {
    LANDERS.lock().unwrap_or_else(PoisonError::into_inner)
}

fn lander_for(event_loop: &Bound<'_, PyAny>) -> PyResult<Arc<Lander>> {
    let key = event_loop.as_ptr() as usize;
    if let Some(lander) = landers().get(&key) {
        return Ok(lander.clone());
    }
    // A new loop (async_to_sync makes one per call): first forget closed ones.
    let py = event_loop.py();
    let all: Vec<(usize, Arc<Lander>)> = landers().iter().map(|(k, l)| (*k, l.clone())).collect();
    for (k, lander) in all {
        let closed = match lander.event_loop.get(py) {
            Some(l) => l.call_method0(intern!(py, "is_closed"))?.is_truthy()?,
            None => true,
        };
        if closed {
            forget_lander(k, &lander);
        }
    }
    let lander = new_lander(event_loop, key)?;
    let old = landers().insert(key, lander.clone());
    if let Some(old) = old {
        old.close();
    }
    Ok(lander)
}

/// A loop closed while still referenced never takes its batch, nor gets collected:
/// check loops that leave a batch waiting, and put back the results of closed ones.
async fn sweep_landers() {
    let mut tick = tokio::time::interval(LANDER_STALE);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let stale: Vec<(usize, Arc<Lander>)> = landers()
            .iter()
            .filter(|(_, l)| {
                l.lock()
                    .woken_at
                    .is_some_and(|t| t.elapsed() >= LANDER_STALE)
            })
            .map(|(k, l)| (*k, l.clone()))
            .collect();
        if stale.is_empty() {
            continue;
        }
        let _ = Python::try_attach(|py| {
            for (key, lander) in stale {
                let closed = lander.event_loop.get(py).is_none_or(|l| {
                    l.call_method0(intern!(py, "is_closed"))
                        .and_then(|c| c.is_truthy())
                        .unwrap_or(true)
                });
                if closed {
                    forget_lander(key, &lander);
                }
            }
        });
    }
}

fn forget_lander(key: usize, lander: &Arc<Lander>) {
    {
        let mut map = landers();
        if map.get(&key).is_some_and(|l| Arc::ptr_eq(l, lander)) {
            map.remove(&key);
        }
    }
    lander.close();
}

fn new_lander(event_loop: &Bound<'_, PyAny>, key: usize) -> PyResult<Arc<Lander>> {
    static SWEEPER: PerProcess<()> = PerProcess::new();
    let py = event_loop.py();
    let loop_ref = match PyWeakrefReference::new_with(event_loop, LoopGone(key)) {
        Ok(r) => LoopRef::Weak(r.unbind()),
        Err(e) if e.is_instance_of::<PyTypeError>(py) => {
            LoopRef::Strong(event_loop.clone().unbind())
        }
        Err(e) => return Err(e),
    };
    let lander = Arc::new(Lander {
        event_loop: loop_ref,
        queue: Mutex::default(),
    });
    SWEEPER.get_or_try_init(|| {
        runtime_handle()?.spawn(sweep_landers());
        PyResult::Ok(())
    })?;
    #[cfg(unix)]
    {
        let (rx, tx) = UnixStream::pair()?;
        rx.set_nonblocking(true)?;
        tx.set_nonblocking(true)?;
        let fd = rx.as_raw_fd();
        lander.lock().wake = Some(Wake { rx, tx });
        let wakeup = Wakeup(lander.clone());
        match event_loop.call_method1(intern!(py, "add_reader"), (fd, wakeup)) {
            Ok(_) => {}
            Err(e) if e.is_instance_of::<pyo3::exceptions::PyNotImplementedError>(py) => {
                lander.lock().wake = None
            }
            Err(e) => return Err(e),
        }
    }
    Ok(lander)
}

/// Weakref callback: the loop was collected.
#[pyclass(frozen)]
struct LoopGone(usize);

#[pymethods]
impl LoopGone {
    fn __call__(&self, _weakref: &Bound<'_, PyAny>) {
        let lander = landers().remove(&self.0);
        if let Some(lander) = lander {
            lander.close();
        }
    }
}

/// `add_reader` callback: lands the batch on the loop thread.
#[cfg(unix)]
#[pyclass(frozen)]
struct Wakeup(Arc<Lander>);

#[cfg(unix)]
#[pymethods]
impl Wakeup {
    fn __call__(&self, py: Python<'_>) -> PyResult<()> {
        land_all(py, self.0.take())
    }
}

#[pyclass(frozen)]
struct Drain {
    lander: Arc<Lander>,
    ran: AtomicBool,
}

#[pymethods]
impl Drain {
    fn __call__(&self, py: Python<'_>) -> PyResult<()> {
        self.ran.store(true, Ordering::Relaxed);
        land_all(py, self.lander.take())
    }
}

impl Drop for Drain {
    fn drop(&mut self) {
        // Never ran (the loop closed first): no other Drain is scheduled, so the whole
        // batch is ours, and dropping it puts the messages back.
        if !self.ran.load(Ordering::Relaxed) {
            drop(self.lander.take());
        }
    }
}

#[pyclass(frozen)]
struct AbortOnCancel(tokio::task::AbortHandle);

#[pymethods]
impl AbortOnCancel {
    fn __call__(&self, future: &Bound<'_, PyAny>) -> PyResult<()> {
        if future
            .call_method0(intern!(future.py(), "cancelled"))?
            .is_truthy()?
        {
            self.0.abort();
        }
        Ok(())
    }
}

/// Runs `call` on the runtime and resolves an asyncio future on the running loop with
/// its result, through the loop's [`Lander`]. Cancelling the future aborts the call.
fn spawn_call<'py, F>(py: Python<'py>, call: F) -> PyResult<Bound<'py, PyAny>>
where
    F: Future<Output = PyResult<Value>> + Send + 'static,
{
    static GET_RUNNING_LOOP: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
    let event_loop = GET_RUNNING_LOOP
        .import(py, "asyncio", "get_running_loop")?
        .call0()?;
    let future = event_loop.call_method0(intern!(py, "create_future"))?;
    let lander = lander_for(&event_loop)?;
    let weak = PyWeakrefReference::new(&future)?.unbind();
    let task = runtime_handle()?.spawn(async move {
        let result = AssertUnwindSafe(call)
            .catch_unwind()
            .await
            .unwrap_or_else(|panic| Err(PanicException::new_err(panic_message(&*panic))));
        lander.push(Landing {
            future: weak,
            result: Some(result),
        });
    });
    future.call_method1(
        intern!(py, "add_done_callback"),
        (AbortOnCancel(task.abort_handle()),),
    )?;
    Ok(future)
}

fn panic_message(panic: &(dyn std::any::Any + Send)) -> String {
    let msg = panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("unknown error");
    format!("rust future panicked: {msg}")
}

async fn done(call: impl Future<Output = Result<(), Error>>) -> PyResult<Value> {
    call.await.map(|()| Value::None).map_err(to_py)
}

fn check_channel(name: &str) -> PyResult<()> {
    if is_valid_channel(name) {
        Ok(())
    } else {
        Err(invalid_channel())
    }
}

/// Channels' TypeError and message, as `require_valid_channel_name` raises it.
fn invalid_channel() -> PyErr {
    PyTypeError::new_err(
        "Channel name must be a valid unicode string with length < 100 containing only \
         ASCII alphanumerics, hyphens, underscores, or periods.",
    )
}

fn check_group(name: &str) -> PyResult<()> {
    if is_valid_group(name) {
        Ok(())
    } else {
        Err(PyValueError::new_err(format!(
            "invalid group name {name:?}"
        )))
    }
}

fn tls_config(mut tls: HashMap<String, String>) -> PyResult<crate::tls::Tls> {
    let ca = tls
        .remove("ca")
        .ok_or_else(|| PyValueError::new_err("tls needs a \"ca\" (the broker's CA bundle)"))?;
    let cert = tls.remove("cert");
    let key = tls.remove("key");
    let server_name = tls.remove("server_name");
    if let Some(unknown) = tls.keys().next() {
        return Err(PyValueError::new_err(format!(
            "unknown tls setting {unknown:?}: expected ca, cert, key, server_name"
        )));
    }
    let cert_key = match (&cert, &key) {
        (Some(c), Some(k)) => Some((Path::new(c), Path::new(k))),
        (None, None) => None,
        _ => {
            return Err(PyValueError::new_err(
                "tls \"cert\" and \"key\" go together",
            ))
        }
    };
    crate::tls::Tls::new(Path::new(&ca), cert_key, server_name).map_err(PyValueError::new_err)
}

fn seconds(name: &str, value: f64) -> PyResult<Duration> {
    Duration::try_from_secs_f64(value)
        .map_err(|_| PyValueError::new_err(format!("{name} must be >= 0, got {value}")))
}

#[pymethods]
impl Client {
    #[new]
    #[pyo3(signature = (
        hosts, *, tls=None, expiry=60.0, local_capacity=100,
        connect_timeout=5.0, heartbeat_ms=None, worker_threads=None,
    ))]
    fn new(
        hosts: Vec<String>,
        tls: Option<HashMap<String, String>>,
        expiry: f64,
        local_capacity: usize,
        connect_timeout: f64,
        heartbeat_ms: Option<u32>,
        worker_threads: Option<usize>,
    ) -> PyResult<Self> {
        // First host only; sharding across brokers is a later design (plan Phase 7).
        let host = hosts
            .into_iter()
            .next()
            .ok_or_else(|| PyValueError::new_err("hosts is empty"))?;
        if let Some(n) = worker_threads {
            runtime::set_worker_threads(n);
        }
        Ok(Self {
            cfg: client::Config {
                host,
                expiry: seconds("expiry", expiry)?,
                local_capacity: local_capacity.max(1),
                connect_timeout: seconds("connect_timeout", connect_timeout)?,
                heartbeat_ms,
                tls: tls.map(tls_config).transpose()?,
            },
            core: PerProcess::new(),
        })
    }

    /// This process's key (`token!`): specific channels whose token matches are ours.
    #[getter]
    fn proc_key(&self) -> PyResult<String> {
        Ok(self.core()?.proc_key().to_owned())
    }

    /// True if `channel` is a specific channel of this process. Raises Channels'
    /// `TypeError` for an invalid name.
    fn owns(&self, channel: &str) -> PyResult<bool> {
        check_channel(channel)?;
        Ok(self.core()?.owns(channel))
    }

    #[pyo3(signature = (prefix = "specific"))]
    fn new_channel<'py>(&self, py: Python<'py>, prefix: &str) -> PyResult<Bound<'py, PyAny>> {
        let core = self.core()?;
        if !core.is_valid_prefix(prefix) {
            return Err(invalid_channel());
        }
        let prefix = prefix.to_owned();
        spawn_call(py, async move {
            core.new_channel(&prefix)
                .await
                .map(Value::Str)
                .map_err(to_py)
        })
    }

    fn send<'py>(
        &self,
        py: Python<'py>,
        channel: String,
        message: &Bound<'py, PyAny>,
        ttl_ms: u32,
    ) -> PyResult<Bound<'py, PyAny>> {
        check_channel(&channel)?;
        let payload = encode_message(message)?;
        let core = self.core()?;
        spawn_call(
            py,
            done(async move { core.send(channel, payload, ttl_ms).await }),
        )
    }

    /// The next message already queued for `channel`, or `None`. No future and no
    /// runtime thread: the layer tries this before `receive`. Raises `ValueError` for a
    /// specific channel of another process.
    fn receive_now<'py>(
        &self,
        py: Python<'py>,
        channel: &str,
    ) -> PyResult<Option<Bound<'py, PyAny>>> {
        check_channel(channel)?;
        let core = self.core()?;
        if channel.contains('!') && !core.owns(channel) {
            return Err(PyValueError::new_err("Wrong client prefix"));
        }
        core.try_receive_now(channel)
            .map(|payload| convert::decode(py, &payload))
            .transpose()
    }

    /// If the awaiting task is cancelled after the message left the broker but before
    /// Python saw it, the message goes back to the front of its channel.
    fn receive<'py>(&self, py: Python<'py>, channel: String) -> PyResult<Bound<'py, PyAny>> {
        check_channel(&channel)?;
        let core = self.core()?;
        // No fast path here: callers try `receive_now` first, and `Client::receive`
        // takes a message queued since then without a round trip to the broker.
        spawn_call(py, async move {
            let payload = core.receive(&channel).await.map_err(to_py)?;
            Ok(Value::Message {
                core,
                channel,
                payload,
            })
        })
    }

    fn group_add<'py>(
        &self,
        py: Python<'py>,
        group: String,
        channel: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        check_group(&group)?;
        check_channel(&channel)?;
        let core = self.core()?;
        spawn_call(
            py,
            done(async move { core.group_add(group, channel).await }),
        )
    }

    fn group_discard<'py>(
        &self,
        py: Python<'py>,
        group: String,
        channel: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        check_group(&group)?;
        check_channel(&channel)?;
        let core = self.core()?;
        spawn_call(
            py,
            done(async move { core.group_discard(group, channel).await }),
        )
    }

    fn group_send<'py>(
        &self,
        py: Python<'py>,
        group: String,
        message: &Bound<'py, PyAny>,
        ttl_ms: u32,
    ) -> PyResult<Bound<'py, PyAny>> {
        check_group(&group)?;
        let payload = encode_message(message)?;
        let core = self.core()?;
        spawn_call(
            py,
            done(async move { core.group_send(group, payload, ttl_ms).await }),
        )
    }

    fn flush<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let core = self.core()?;
        spawn_call(py, done(async move { core.flush().await }))
    }

    /// Closes this process's connection. The next call opens a new one, with a new
    /// process key: specific channels named before `close()` no longer route here.
    fn close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        if let Some(core) = self.core.take() {
            core.close();
        }
        spawn_call(py, async { Ok(Value::None) })
    }

    /// Puts a received message back at the front of its channel, for a task cancelled
    /// after its `receive` future already held the message.
    fn put_back(&self, channel: &str, message: &Bound<'_, PyAny>) -> PyResult<()> {
        check_channel(channel)?;
        self.core()?.put_back(channel, encode_message(message)?);
        Ok(())
    }

    /// Drops this process's connection as a network failure would, and stays away for
    /// `hold` seconds before reconnecting (tests only). Resolves once it's dropped.
    #[pyo3(signature = (hold = 0.0))]
    fn _reconnect<'py>(&self, py: Python<'py>, hold: f64) -> PyResult<Bound<'py, PyAny>> {
        let hold = seconds("hold", hold)?;
        let core = self.core()?;
        spawn_call(py, async move {
            core.bounce(hold).await;
            Ok(Value::None)
        })
    }

    fn stats<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let core = self.core()?;
        let stats = PyDict::new(py);
        stats.set_item("proc_key", core.proc_key())?;
        stats.set_item("pending", core.pending_count())?;
        stats.set_item("local_queues", core.local_count())?;
        stats.set_item(
            "local_dropped",
            core.stats.local_dropped.load(Ordering::Relaxed),
        )?;
        stats.set_item("connects", core.stats.connects.load(Ordering::Relaxed))?;
        stats.set_item("delivered", core.stats.delivered.load(Ordering::Relaxed))?;
        Ok(stats)
    }
}
