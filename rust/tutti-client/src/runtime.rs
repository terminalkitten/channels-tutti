//! One tokio runtime per OS process, rebuilt after `fork()`.
//!
//! pyo3-async-runtimes' own tokio runtime is a process-wide static: in a forked child
//! (gunicorn, uvicorn workers) it has no worker threads and futures never run. This
//! module plugs a fork-aware runtime into pyo3-async-runtimes' generic API instead.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::task::{Context, Poll};

use arc_swap::ArcSwapOption;
use pyo3_async_runtimes::generic::{ContextExt, JoinError, Runtime as GenericRuntime};
use pyo3_async_runtimes::TaskLocals;
use tokio::runtime::{Builder, Handle, Runtime};

static FORKS: AtomicU64 = AtomicU64::new(0);

/// Counts forks (in a `pthread_atfork` child handler): no getpid per call.
pub fn forks() -> u64 {
    #[cfg(unix)]
    {
        static WATCH: std::sync::Once = std::sync::Once::new();
        WATCH.call_once(|| {
            extern "C" fn child() {
                FORKS.fetch_add(1, Ordering::Relaxed);
            }
            // SAFETY: the handler only bumps an atomic, which is async-signal-safe.
            #[allow(unsafe_code)]
            unsafe {
                libc::pthread_atfork(None, None, Some(child));
            }
        });
    }
    FORKS.load(Ordering::Relaxed)
}

/// A value of this process, rebuilt after a fork; reads take no lock.
pub struct PerProcess<T> {
    slot: ArcSwapOption<(u64, T)>,
    init: Mutex<()>,
}

impl<T: Clone> PerProcess<T> {
    pub const fn new() -> Self {
        Self {
            slot: ArcSwapOption::const_empty(),
            init: Mutex::new(()),
        }
    }

    fn current(&self, generation: u64) -> Option<T> {
        let slot = self.slot.load();
        slot.as_ref()
            .filter(|s| s.0 == generation)
            .map(|s| s.1.clone())
    }

    pub fn get_or_init(&self, init: impl FnOnce() -> T) -> T {
        let generation = forks();
        if let Some(value) = self.current(generation) {
            return value;
        }
        let _init = self.init.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(value) = self.current(generation) {
            return value;
        }
        let value = init();
        self.slot.store(Some(Arc::new((generation, value.clone()))));
        value
    }

    /// Takes the value, whichever process it belongs to.
    pub fn take(&self) -> Option<T> {
        let _init = self.init.lock().unwrap_or_else(PoisonError::into_inner);
        self.slot.swap(None).map(|s| s.1.clone())
    }
}

impl<T: Clone> Default for PerProcess<T> {
    fn default() -> Self {
        Self::new()
    }
}

static RUNTIME: PerProcess<Handle> = PerProcess::new();
static WORKER_THREADS: OnceLock<usize> = OnceLock::new();

/// Sets the worker thread count. Only the first call counts, and only before first use.
pub fn set_worker_threads(n: usize) {
    let _ = WORKER_THREADS.set(n.max(1));
}

/// The runtime of the current process, created on first use and after a fork.
pub fn handle() -> Handle {
    RUNTIME.get_or_init(|| {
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
        runtime.handle().clone()
    })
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
