//! One tokio runtime per OS process, rebuilt after `fork()`.
//!
//! pyo3-async-runtimes' own tokio runtime is a process-wide static: in a forked child
//! (gunicorn, uvicorn workers) it has no worker threads and futures never run. This
//! module plugs a fork-aware runtime into pyo3-async-runtimes' generic API instead.

use std::convert::Infallible;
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

/// Changes in a forked child: a fork count (from a `pthread_atfork` child handler, so no
/// getpid per call), or the process id if the handler can't be registered.
pub fn generation() -> u64 {
    #[cfg(unix)]
    {
        static WATCHING: OnceLock<bool> = OnceLock::new();
        let watching = *WATCHING.get_or_init(|| {
            extern "C" fn child() {
                FORKS.fetch_add(1, Ordering::Relaxed);
            }
            // SAFETY: the handler only bumps an atomic, which is async-signal-safe.
            #[allow(unsafe_code)]
            let rc = unsafe { libc::pthread_atfork(None, None, Some(child)) };
            rc == 0
        });
        if !watching {
            return u64::from(std::process::id());
        }
    }
    FORKS.load(Ordering::Relaxed)
}

/// A value of this process, rebuilt after a fork; reads take no lock.
///
/// A value of another process (the parent, before a fork) is never dropped: its
/// runtime's threads don't exist here, and waking them can hang or crash.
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
        let Ok(value) = self.get_or_try_init::<Infallible>(|| Ok(init()));
        value
    }

    pub fn get_or_try_init<E>(&self, init: impl FnOnce() -> Result<T, E>) -> Result<T, E> {
        self.get_or_try_init_at(generation(), init)
    }

    fn get_or_try_init_at<E>(
        &self,
        generation: u64,
        init: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E> {
        if let Some(value) = self.current(generation) {
            return Ok(value);
        }
        let _init = self.init.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(value) = self.current(generation) {
            return Ok(value);
        }
        let value = init()?;
        let old = self.slot.swap(Some(Arc::new((generation, value.clone()))));
        // Only another process's value can be here.
        std::mem::forget(old);
        Ok(value)
    }

    /// Takes this process's value.
    pub fn take(&self) -> Option<T> {
        self.take_at(generation())
    }

    fn take_at(&self, generation: u64) -> Option<T> {
        let _init = self.init.lock().unwrap_or_else(PoisonError::into_inner);
        let old = self.slot.swap(None)?;
        if old.0 != generation {
            std::mem::forget(old);
            return None;
        }
        Some(old.1.clone())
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
pub fn try_handle() -> std::io::Result<Handle> {
    RUNTIME.get_or_try_init(|| {
        let threads = *WORKER_THREADS
            .get_or_init(|| std::thread::available_parallelism().map_or(1, |n| n.get().min(4)));
        let runtime: Runtime = Builder::new_multi_thread()
            .worker_threads(threads)
            .thread_name("tutti")
            .enable_all()
            .build()?;
        // Leaked on purpose: one per process, and a runtime inherited across fork() must
        // never be dropped (its threads don't exist in the child).
        let runtime: &'static Runtime = Box::leak(Box::new(runtime));
        Ok(runtime.handle().clone())
    })
}

/// [`try_handle`], for callers that ran it before in this process.
pub fn handle() -> Handle {
    try_handle().expect("can't start the tokio runtime")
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use super::PerProcess;

    struct Counted(&'static AtomicUsize);

    impl Drop for Counted {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn values_of_another_generation_are_never_dropped() {
        static DROPS: AtomicUsize = AtomicUsize::new(0);
        let slot: PerProcess<Arc<Counted>> = PerProcess::new();
        let _ = slot.get_or_try_init_at::<()>(0, || Ok(Arc::new(Counted(&DROPS))));
        let _ = slot.get_or_try_init_at::<()>(1, || Ok(Arc::new(Counted(&DROPS))));
        assert_eq!(DROPS.load(Ordering::Relaxed), 0);
        assert!(slot.take_at(2).is_none());
        assert_eq!(DROPS.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn take_returns_this_generations_value() {
        static DROPS: AtomicUsize = AtomicUsize::new(0);
        let slot: PerProcess<Arc<Counted>> = PerProcess::new();
        let _ = slot.get_or_try_init_at::<()>(3, || Ok(Arc::new(Counted(&DROPS))));
        drop(slot.take_at(3));
        assert_eq!(DROPS.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn init_errors_leave_the_slot_empty() {
        let slot: PerProcess<u8> = PerProcess::new();
        assert_eq!(slot.get_or_try_init_at(0, || Err("no")), Err("no"));
        assert_eq!(slot.get_or_try_init_at::<()>(0, || Ok(1)), Ok(1));
    }
}
