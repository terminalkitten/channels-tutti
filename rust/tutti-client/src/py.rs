//! `channels_tutti._core.Client`: the Python face of [`crate::client::Client`].

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use pyo3::exceptions::{
    PyConnectionError, PyNotImplementedError, PyRuntimeError, PyTypeError, PyValueError,
};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyType};
use pyo3_async_runtimes::generic::future_into_py;
use tutti_protocol::names::{
    is_valid_wire_channel as is_valid_channel, is_valid_wire_group as is_valid_group,
};
use tutti_protocol::ErrorCode;

use crate::client::{self, Error};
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

/// A received message, decoded into a dict once the GIL is held.
struct Message(Bytes);

impl<'py> IntoPyObject<'py> for Message {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let value: rmpv::Value = rmp_serde::from_slice(&self.0)
            .map_err(|e| PyValueError::new_err(format!("can't decode message: {e}")))?;
        Ok(pythonize::pythonize(py, &value)?)
    }
}

/// Encodes a message dict to msgpack: None, bool, int, float, str, bytes, list, tuple
/// (decoded as list) and dict, like channels_redis' serializer.
fn encode_message(message: &Bound<'_, PyAny>) -> PyResult<Bytes> {
    if !message.is_instance_of::<PyDict>() {
        return Err(PyTypeError::new_err("message must be a dict"));
    }
    let value: rmpv::Value = pythonize::depythonize(message)
        .map_err(|e| PyTypeError::new_err(format!("can't serialize message: {e}")))?;
    let raw = rmp_serde::to_vec(&value)
        .map_err(|e| PyTypeError::new_err(format!("can't serialize message: {e}")))?;
    Ok(Bytes::from(raw))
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

fn seconds(name: &str, value: f64) -> PyResult<Duration> {
    Duration::try_from_secs_f64(value)
        .map_err(|_| PyValueError::new_err(format!("{name} must be >= 0, got {value}")))
}

#[pymethods]
impl Client {
    #[new]
    #[pyo3(signature = (
        hosts, *, secret=None, tls=None, expiry=60.0, local_capacity=100,
        connect_timeout=5.0, heartbeat_ms=None, worker_threads=None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        hosts: Vec<String>,
        secret: Option<Bound<'_, PyAny>>,
        tls: Option<Bound<'_, PyAny>>,
        expiry: f64,
        local_capacity: usize,
        connect_timeout: f64,
        heartbeat_ms: Option<u32>,
        worker_threads: Option<usize>,
    ) -> PyResult<Self> {
        if secret.is_some() {
            return Err(PyNotImplementedError::new_err(
                "shared-secret auth isn't supported yet",
            ));
        }
        if tls.is_some() {
            return Err(PyNotImplementedError::new_err("TLS isn't supported yet"));
        }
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
    fn new_channel(&self, prefix: &str) -> PyResult<String> {
        let name = self.core().new_channel(prefix);
        check_channel(&name)?;
        Ok(name)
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

    fn receive<'py>(&self, py: Python<'py>, channel: String) -> PyResult<Bound<'py, PyAny>> {
        check_channel(&channel)?;
        let core = self.core();
        future_into_py::<ProcRuntime, _, _>(py, async move {
            core.receive(channel).await.map(Message).map_err(to_py)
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
            "delivered",
            core.stats
                .delivered
                .load(std::sync::atomic::Ordering::Relaxed),
        )?;
        Ok(stats)
    }
}
