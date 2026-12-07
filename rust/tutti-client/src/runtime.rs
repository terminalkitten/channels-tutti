//! One tokio runtime per OS process, rebuilt after `fork()`.
//!
//! pyo3-async-runtimes' own tokio runtime is a process-wide static: in a forked child
//! (gunicorn, uvicorn workers) it has no worker threads and futures never run. This
//! module plugs a fork-aware runtime into pyo3-async-runtimes' generic API instead.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Mutex, OnceLock, PoisonError};
use std::task::{Context, Poll};

use pyo3_async_runtimes::generic::{ContextExt, JoinError, Runtime as GenericRuntime};
use pyo3_async_runtimes::TaskLocals;
use tokio::runtime::{Builder, Handle, Runtime};

struct ProcessRuntime {
    pid: u32,
    handle: Handle,
}

static RUNTIME: Mutex<Option<ProcessRuntime>> = Mutex::new(None);
static WORKER_THREADS: OnceLock<usize> = OnceLock::new();

/// Sets the worker thread count. Only the first call counts, and only before first use.
pub fn set_worker_threads(n: usize) {
    let _ = WORKER_THREADS.set(n.max(1));
}

/// The runtime of the current process, created on first use and after a fork.
pub fn handle() -> Handle {
    let mut slot = RUNTIME.lock().unwrap_or_else(PoisonError::into_inner);
    let pid = std::process::id();
    if let Some(rt) = slot.as_ref().filter(|rt| rt.pid == pid) {
        return rt.handle.clone();
    }
    let threads = *WORKER_THREADS
        .get_or_init(|| std::thread::available_parallelism().map_or(1, |n| n.get().min(4)));
    let runtime: Runtime = Builder::new_multi_thread()
        .worker_threads(threads)
        .thread_name("tutti")
        .enable_all()
        .build()
        .expect("can't start the tokio runtime");
    // Leaked on purpose: one per process, and a runtime inherited across fork() must
    // never be dropped (its threads don't exist in the child).
    let runtime: &'static Runtime = Box::leak(Box::new(runtime));
    *slot = Some(ProcessRuntime {
        pid,
        handle: runtime.handle().clone(),
    });
    runtime.handle().clone()
}

/// pyo3-async-runtimes adapter: spawns Python-awaited futures on [`handle`].
pub struct ProcRuntime;

pub struct Join(tokio::task::JoinHandle<()>);
pub struct JoinErr(tokio::task::JoinError);

impl JoinError for JoinErr {
    fn is_panic(&self) -> bool {
        self.0.is_panic()
    }
    fn into_panic(self) -> Box<dyn std::any::Any + Send + 'static> {
        self.0.into_panic()
    }
}

impl Future for Join {
    type Output = Result<(), JoinErr>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx).map_err(JoinErr)
    }
}

impl GenericRuntime for ProcRuntime {
    type JoinError = JoinErr;
    type JoinHandle = Join;

    fn spawn<F>(fut: F) -> Self::JoinHandle
    where
        F: Future<Output = ()> + Send + 'static,
    {
        Join(handle().spawn(fut))
    }

    fn spawn_blocking<F>(f: F) -> Self::JoinHandle
    where
        F: FnOnce() + Send + 'static,
    {
        Join(handle().spawn_blocking(f))
    }
}

tokio::task_local! {
    static TASK_LOCALS: std::cell::OnceCell<TaskLocals>;
}

impl ContextExt for ProcRuntime {
    fn scope<F, R>(locals: TaskLocals, fut: F) -> Pin<Box<dyn Future<Output = R> + Send>>
    where
        F: Future<Output = R> + Send + 'static,
    {
        let cell = std::cell::OnceCell::new();
        let _ = cell.set(locals);
        Box::pin(TASK_LOCALS.scope(cell, fut))
    }

    fn get_task_locals() -> Option<TaskLocals> {
        TASK_LOCALS
            .try_with(|c| c.get().cloned())
            .unwrap_or_default()
    }
}
