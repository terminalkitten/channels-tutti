//! `channels_tutti._core.Client`: the Python face of [`crate::client::Client`].

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use pyo3::exceptions::{PyConnectionError, PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyType};
use pyo3_async_runtimes::generic::future_into_py;
use tutti_protocol::names::{
    is_valid_wire_channel as is_valid_channel, is_valid_wire_group as is_valid_group,
};
use tutti_protocol::ErrorCode;

use crate::client::{self, Error};
use crate::convert;
use crate::runtime::{self, ProcRuntime};

#[pyclass(module = "channels_tutti._core", frozen)]
pub struct Client {
    cfg: client::Config,
    /// The connection of the current process: rebuilt after fork(), so a child never
    /// writes on its parent's socket.
    core: Mutex<Option<(u32, Arc<client::Client>)>>,
}

impl Client {
    fn core(&self) -> Arc<client::Client> {
        let pid = std::process::id();
        let mut slot = self.core.lock().unwrap_or_else(PoisonError::into_inner);
        match slot.as_ref() {
            Some((owner, core)) if *owner == pid => core.clone(),
            _ => {
                let handle = runtime::handle();
                let _in_runtime = handle.enter();
                let core = client::Client::start(self.cfg.clone());
                *slot = Some((pid, core.clone()));
                core
            }
        }
    }
}

/// Encodes a message dict to msgpack, as channels_redis' serializer does (see `convert`).
fn encode_message(message: &Bound<'_, PyAny>) -> PyResult<Bytes> {
    if !message.is_instance_of::<PyDict>() {
        return Err(PyTypeError::new_err("message must be a dict"));
    }
    Ok(Bytes::from(convert::encode(message)?))
}

fn to_py(err: Error) -> PyErr {
    match err {
        Error::Connection(msg) => PyConnectionError::new_err(msg),
        Error::Broker(ErrorCode::ChannelFull, msg) => Python::attach(|py| {
            match py
                .import("channels.exceptions")
                .and_then(|m| m.getattr("ChannelFull"))
            {
                Ok(cls) => match cls.cast_into::<PyType>() {
                    Ok(cls) => PyErr::from_type(cls, msg),
                    Err(e) => e.into(),
                },
                Err(e) => e,
            }
        }),
        Error::Broker(ErrorCode::InvalidName, msg) => PyValueError::new_err(msg),
        Error::Broker(code, msg) => {
            PyRuntimeError::new_err(format!("broker error {code:?}: {msg}"))
        }
    }
}

/// Runs on the event loop with a receive's result: completes the future, or puts the
/// message back if the future was cancelled meanwhile (or never runs: see Drop).
#[pyclass(frozen)]
struct Landing {
    core: Arc<client::Client>,
    channel: String,
    future: Py<PyAny>,
    result: Mutex<Option<Result<Bytes, Error>>>,
}

impl Landing {
    fn take(&self) -> Option<Result<Bytes, Error>> {
        self.result
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }
}

#[pymethods]
impl Landing {
    fn __call__(&self, py: Python<'_>) -> PyResult<()> {
        let Some(result) = self.take() else {
            return Ok(());
        };
        let future = self.future.bind(py);
        if future.call_method0("done")?.is_truthy()? {
            if let Ok(payload) = result {
                self.core.put_back(&self.channel, payload);
            }
            return Ok(());
        }
        match result.map_err(to_py).and_then(|p| convert::decode(py, &p)) {
            Ok(message) => future.call_method1("set_result", (message,))?,
            Err(e) => future.call_method1("set_exception", (e.into_value(py),))?,
        };
        Ok(())
    }
}

impl Drop for Landing {
    fn drop(&mut self) {
        if let Some(Ok(payload)) = self.take() {
            self.core.put_back(&self.channel, payload);
        }
    }
}

/// A done-callback: cancelling the Python future stops the receive (and its guard
/// cancels the RECV at the broker).
#[pyclass(frozen)]
struct AbortOnCancel(tokio::task::AbortHandle);

#[pymethods]
impl AbortOnCancel {
    fn __call__(&self, future: &Bound<'_, PyAny>) -> PyResult<()> {
        if future.call_method0("cancelled")?.is_truthy()? {
            self.0.abort();
        }
        Ok(())
    }
}

fn check_channel(name: &str) -> PyResult<()> {
    if is_valid_channel(name) {
        Ok(())
    } else {
        Err(PyValueError::new_err(format!(
            "invalid channel name {name:?}"
        )))
    }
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

/// The layer's `tls` setting: `{"ca": path, "cert": path, "key": path, "server_name": name}`.
/// `ca` is required; `cert` and `key` (mTLS) go together.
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
    #[allow(clippy::too_many_arguments)]
    fn new(
        hosts: Vec<String>,
        tls: Option<HashMap<String, String>>,
        expiry: f64,
        local_capacity: usize,
        connect_timeout: f64,
        heartbeat_ms: Option<u32>,
        worker_threads: Option<usize>,
    ) -> PyResult<Self> {
        // ponytail: first host only; sharding across brokers is a later design (plan Phase 7).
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
            core: Mutex::new(None),
        })
    }

    /// This process's key (`token!`): specific channels whose token matches are ours.
    #[getter]
    fn proc_key(&self) -> String {
        self.core().proc_key()
    }

    #[pyo3(signature = (prefix = "specific"))]
    fn new_channel<'py>(&self, py: Python<'py>, prefix: &str) -> PyResult<Bound<'py, PyAny>> {
        let core = self.core();
        check_channel(&core.channel_name(prefix))?;
        let prefix = prefix.to_owned();
        future_into_py::<ProcRuntime, _, _>(py, async move {
            core.new_channel(&prefix).await.map_err(to_py)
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
        let core = self.core();
        future_into_py::<ProcRuntime, _, _>(py, async move {
            core.send(channel, payload, ttl_ms).await.map_err(to_py)
        })
    }

    /// Not `future_into_py`: if the awaiting task is cancelled after the message left
    /// the broker but before Python saw it, `future_into_py` drops the result. Here the
    /// message goes back to the front of its channel instead.
    fn receive<'py>(&self, py: Python<'py>, channel: String) -> PyResult<Bound<'py, PyAny>> {
        check_channel(&channel)?;
        let core = self.core();
        let event_loop = py.import("asyncio")?.call_method0("get_running_loop")?;
        let future = event_loop.call_method0("create_future")?;
        let (fut, ev) = (future.clone().unbind(), event_loop.unbind());
        let task = runtime::handle().spawn(async move {
            let result = core.receive(channel.clone()).await;
            Python::attach(|py| {
                let landing = Landing {
                    core: core.clone(),
                    channel: channel.clone(),
                    future: fut,
                    result: Mutex::new(Some(result)),
                };
                if ev
                    .call_method1(py, "call_soon_threadsafe", (landing,))
                    .is_err()
                {
                    // The loop is closed; `landing` was dropped unrun. Nothing to put
                    // back: its Drop does that.
                }
            });
        });
        future.call_method1("add_done_callback", (AbortOnCancel(task.abort_handle()),))?;
        Ok(future)
    }

    fn group_add<'py>(
        &self,
        py: Python<'py>,
        group: String,
        channel: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        check_group(&group)?;
        check_channel(&channel)?;
        let core = self.core();
        future_into_py::<ProcRuntime, _, _>(py, async move {
            core.group_add(group, channel).await.map_err(to_py)
        })
    }

    fn group_discard<'py>(
        &self,
        py: Python<'py>,
        group: String,
        channel: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        check_group(&group)?;
        check_channel(&channel)?;
        let core = self.core();
        future_into_py::<ProcRuntime, _, _>(py, async move {
            core.group_discard(group, channel).await.map_err(to_py)
        })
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
        let core = self.core();
        future_into_py::<ProcRuntime, _, _>(py, async move {
            core.group_send(group, payload, ttl_ms).await.map_err(to_py)
        })
    }

    fn flush<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let core = self.core();
        future_into_py::<ProcRuntime, _, _>(py, async move { core.flush().await.map_err(to_py) })
    }

    /// Closes this process's connection. The next call opens a new one, with a new
    /// process key: specific channels named before `close()` no longer route here.
    fn close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        if let Some((_, core)) = self
            .core
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            core.close();
        }
        future_into_py::<ProcRuntime, _, _>(py, async move { Ok(()) })
    }

    /// Puts a received message back at the front of its channel, for a task cancelled
    /// after its `receive` future already held the message.
    fn put_back(&self, channel: String, message: &Bound<'_, PyAny>) -> PyResult<()> {
        check_channel(&channel)?;
        self.core().put_back(&channel, encode_message(message)?);
        Ok(())
    }

    /// Drops this process's connection as a network failure would, and stays away for
    /// `hold` seconds before reconnecting (tests only). Resolves once it's dropped.
    #[pyo3(signature = (hold = 0.0))]
    fn _reconnect<'py>(&self, py: Python<'py>, hold: f64) -> PyResult<Bound<'py, PyAny>> {
        let hold = seconds("hold", hold)?;
        let core = self.core();
        future_into_py::<ProcRuntime, _, _>(py, async move {
            core.bounce(hold).await;
            Ok(())
        })
    }

    fn stats<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let core = self.core();
        let stats = PyDict::new(py);
        stats.set_item("proc_key", core.proc_key())?;
        stats.set_item("pending", core.pending_count())?;
        stats.set_item("local_queues", core.local_count())?;
        stats.set_item(
            "local_dropped",
            core.stats
                .local_dropped
                .load(std::sync::atomic::Ordering::Relaxed),
        )?;
        stats.set_item(
            "connects",
            core.stats
                .connects
                .load(std::sync::atomic::Ordering::Relaxed),
        )?;
        stats.set_item(
            "delivered",
            core.stats
                .delivered
                .load(std::sync::atomic::Ordering::Relaxed),
        )?;
        Ok(stats)
    }
}
