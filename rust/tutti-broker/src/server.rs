use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpListener;
#[cfg(unix)]
use tokio::net::UnixListener;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::config::Config;
use crate::conn::{self, ConnOpts};
use crate::state::{Limits, State};
use crate::tls::PeerId;

// Longer than a connection takes to drain its queue and say GOODBYE.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(4);
const SWEEP_EVERY: Duration = Duration::from_secs(1);

enum Listener {
    Tcp(TcpListener, Option<TlsAcceptor>),
    #[cfg(unix)]
    Unix(UnixListener, SocketFile),
}

/// A Unix socket file we bound, by path and `(dev, ino)`.
#[cfg(unix)]
struct SocketFile {
    path: PathBuf,
    id: (u64, u64),
}

#[cfg(unix)]
fn file_id(path: &std::path::Path) -> io::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let meta = std::fs::symlink_metadata(path)?;
    Ok((meta.dev(), meta.ino()))
}

/// A broker with its listeners bound, ready to [`run`](Server::run).
pub struct Server {
    state: Arc<State>,
    opts: Arc<ConnOpts>,
    listeners: Vec<Listener>,
    metrics: Option<TcpListener>,
    slots: Arc<Semaphore>,
}

fn invalid(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg)
}

impl Server {
    /// Binds every `--listen` address and the metrics listener.
    pub async fn bind(config: &Config) -> io::Result<Self> {
        let tls = match (&config.tls_cert, &config.tls_key) {
            (Some(cert), Some(key)) => Some(crate::tls::acceptor(
                cert,
                key,
                config.tls_client_ca.as_deref(),
            )?),
            _ => None,
        };
        let mut listeners = Vec::new();
        for url in &config.listen {
            let mut listener = bind_one(url, config.unix_mode).await?;
            if let Listener::Tcp(l, acceptor) = &mut listener {
                let addr = l.local_addr()?;
                *acceptor = tls.clone();
                let mtls = config.tls_client_ca.is_some();
                if let Some(warning) = exposure(addr, acceptor.is_some(), mtls) {
                    tracing::warn!(%addr, "{warning}");
                }
            }
            listeners.push(listener);
        }
        let metrics = match &config.metrics_listen {
            Some(addr) => {
                let listener = TcpListener::bind(addr).await?;
                tracing::info!(addr = %listener.local_addr()?, "metrics on http");
                Some(listener)
            }
            None => None,
        };
        let mut id = [0u8; 8];
        getrandom::fill(&mut id).map_err(io::Error::other)?;
        let server_id = id.iter().map(|b| format!("{b:02x}")).collect();
        Ok(Self {
            state: Arc::new(State::new(Limits {
                default_capacity: config.default_capacity,
                capacities: config.capacity.clone(),
                group_expiry: Duration::from_secs(config.group_expiry),
                flush_enabled: !config.disable_flush,
                grace: Duration::from_millis(config.grace_ms),
                grace_max_bytes: config.grace_max_bytes,
                max_members_per_group: config.max_members_per_group,
                max_groups_per_conn: config.max_groups_per_conn,
                max_queued_bytes: config.max_queued_bytes,
                max_frame_length: config.max_frame_length as usize,
                max_recv_waiters: config.max_recv_waiters,
                max_ttl: Duration::from_secs(config.max_ttl),
            })),
            opts: Arc::new(ConnOpts {
                server_id,
                max_frame_length: config.max_frame_length,
                heartbeat_ms: config.heartbeat_ms,
                outbound_capacity: config.outbound_capacity,
            }),
            listeners,
            metrics,
            slots: Arc::new(Semaphore::new(config.max_connections)),
        })
    }

    /// The metrics listener's address, if any.
    pub fn metrics_addr(&self) -> Option<SocketAddr> {
        self.metrics.as_ref().and_then(|l| l.local_addr().ok())
    }

    /// The bound TCP listener addresses.
    pub fn tcp_addrs(&self) -> Vec<SocketAddr> {
        self.listeners
            .iter()
            .filter_map(|l| match l {
                Listener::Tcp(t, _) => t.local_addr().ok(),
                #[cfg(unix)]
                Listener::Unix(..) => None,
            })
            .collect()
    }

    /// Serves until `shutdown` resolves, then sends GOODBYE `shutdown` to every client
    /// and waits up to 4 s for connections to close.
    pub async fn run(self, shutdown: impl Future<Output = ()>) {
        let token = CancellationToken::new();
        let tracker = TaskTracker::new();
        #[cfg(unix)]
        let mut socket_paths = Vec::new();

        for listener in self.listeners {
            let (state, opts, token2, tasks, slots) = (
                self.state.clone(),
                self.opts.clone(),
                token.clone(),
                tracker.clone(),
                self.slots.clone(),
            );
            match listener {
                Listener::Tcp(l, tls) => {
                    tracker.spawn(async move {
                        loop {
                            let accepted = tokio::select! {
                                () = token2.cancelled() => return,
                                a = l.accept() => a,
                            };
                            match accepted {
                                Ok((stream, peer)) => {
                                    let Some(permit) = admit(&slots, &state) else {
                                        continue;
                                    };
                                    let _ = stream.set_nodelay(true);
                                    let (state, opts, token) =
                                        (state.clone(), opts.clone(), token2.clone());
                                    let Some(tls) = tls.clone() else {
                                        tasks.spawn(async move {
                                            conn::run(stream, None, state, opts, &token).await;
                                            drop(permit);
                                        });
                                        continue;
                                    };
                                    tasks.spawn(async move {
                                        let _permit = permit;
                                        let handshake = tokio::time::timeout(
                                            conn::HELLO_TIMEOUT,
                                            tls.accept(stream),
                                        );
                                        match handshake.await {
                                            Ok(Ok(stream)) => {
                                                let id = stream.get_ref().1.peer_certificates().map(PeerId::of);
                                                if id == Some(None) {
                                                    tracing::info!(%peer, "unreadable client certificate");
                                                    return;
                                                }
                                                conn::run(stream, id.flatten(), state, opts, &token).await;
                                            }
                                            Ok(Err(e)) => {
                                                crate::metrics::inc(&state.metrics.handshake_failures);
                                                tracing::info!(%peer, error = %e, "TLS handshake failed");
                                            }
                                            Err(_) => {
                                                crate::metrics::inc(&state.metrics.handshake_failures);
                                                tracing::info!(%peer, "TLS handshake timed out");
                                            }
                                        }
                                    });
                                }
                                Err(e) => accept_failed(e).await,
                            }
                        }
                    });
                }
                #[cfg(unix)]
                Listener::Unix(l, path) => {
                    socket_paths.push(path);
                    tracker.spawn(async move {
                        loop {
                            let accepted = tokio::select! {
                                () = token2.cancelled() => return,
                                a = l.accept() => a,
                            };
                            match accepted {
                                Ok((stream, _)) => {
                                    let Some(permit) = admit(&slots, &state) else {
                                        continue;
                                    };
                                    let (state, opts, token) =
                                        (state.clone(), opts.clone(), token2.clone());
                                    tasks.spawn(async move {
                                        conn::run(stream, None, state, opts, &token).await;
                                        drop(permit);
                                    });
                                }
                                Err(e) => accept_failed(e).await,
                            }
                        }
                    });
                }
            }
        }

        if let Some(listener) = self.metrics {
            tracker.spawn(crate::metrics::serve(
                listener,
                self.state.clone(),
                token.clone(),
            ));
        }
        let (state, token2) = (self.state.clone(), token.clone());
        tracker.spawn(async move {
            let mut tick = tokio::time::interval(SWEEP_EVERY);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    () = token2.cancelled() => return,
                    _ = tick.tick() => state.sweep(),
                }
            }
        });

        shutdown.await;
        tracing::info!("shutting down");
        token.cancel();
        tracker.close();
        if tokio::time::timeout(SHUTDOWN_GRACE, tracker.wait())
            .await
            .is_err()
        {
            tracing::warn!("connections still open after {SHUTDOWN_GRACE:?}, exiting anyway");
        }
        #[cfg(unix)]
        for file in socket_paths {
            // Another broker may have taken the path over since.
            if file_id(&file.path).ok() == Some(file.id) {
                let _ = std::fs::remove_file(&file.path);
            }
        }
    }
}

/// A connection slot, or `None` at `--max-connections`: the caller drops the stream.
fn admit(slots: &Arc<Semaphore>, state: &State) -> Option<OwnedSemaphorePermit> {
    let permit = slots.clone().try_acquire_owned().ok();
    if permit.is_none() {
        if let Some(total) = crate::metrics::inc_sampled(&state.metrics.refused_connections) {
            tracing::warn!(
                refused_total = total,
                "at --max-connections, refused a connection"
            );
        }
    }
    permit
}

/// Why a TCP listener on `addr` lets anyone who can reach it in, if it does.
fn exposure(addr: SocketAddr, tls: bool, mtls: bool) -> Option<&'static str> {
    if addr.ip().is_loopback() || mtls {
        return None;
    }
    Some(if tls {
        "listening on a non-loopback address with TLS but WITHOUT client certificates: \
         anyone who can reach it can read and send every message; use --tls-client-ca"
    } else {
        "listening on a non-loopback address WITHOUT TLS: anyone who can reach it can \
         read and send every message; use --tls-cert and --tls-client-ca"
    })
}

pub(crate) async fn accept_failed(e: io::Error) {
    tracing::warn!(error = %e, "accept failed");
    tokio::time::sleep(Duration::from_millis(100)).await;
}

async fn bind_one(url: &str, #[allow(unused)] unix_mode: u32) -> io::Result<Listener> {
    if let Some(addr) = url.strip_prefix("tcp://") {
        let listener = TcpListener::bind(addr).await?;
        tracing::info!(addr = %listener.local_addr()?, "listening (tcp)");
        return Ok(Listener::Tcp(listener, None));
    }
    if let Some(path) = url.strip_prefix("unix://") {
        #[cfg(unix)]
        return bind_unix(PathBuf::from(path), unix_mode);
        #[cfg(not(unix))]
        return Err(invalid(format!(
            "unix sockets aren't supported on this platform: {path}"
        )));
    }
    Err(invalid(format!(
        "--listen {url:?}: expected tcp://host:port or unix:///path"
    )))
}

#[cfg(unix)]
fn bind_unix(path: PathBuf, mode: u32) -> io::Result<Listener> {
    use std::os::unix::fs::{DirBuilderExt, FileTypeExt, PermissionsExt};

    match std::fs::symlink_metadata(&path) {
        Ok(meta) if meta.file_type().is_socket() => {
            if std::os::unix::net::UnixStream::connect(&path).is_ok() {
                return Err(io::Error::new(
                    io::ErrorKind::AddrInUse,
                    format!("{} is in use by a running broker", path.display()),
                ));
            }
            std::fs::remove_file(&path)?;
        }
        Ok(_) => {
            return Err(invalid(format!(
                "{} exists and isn't a socket",
                path.display()
            )))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    // Binds in a private directory and moves the socket into place, so it's never
    // reachable with umask permissions.
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(std::path::Path::new("."));
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let private = parent.join(format!(".tutti-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&private);
    std::fs::DirBuilder::new().mode(0o700).create(&private)?;
    let bound = (|| -> io::Result<UnixListener> {
        let tmp = private.join("s");
        let listener = UnixListener::bind(&tmp)?;
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(mode))?;
        std::fs::rename(&tmp, &path)?;
        Ok(listener)
    })();
    let _ = std::fs::remove_dir_all(&private);
    let listener = bound?;
    let id = file_id(&path)?;
    tracing::info!(path = %path.display(), mode = format!("{mode:o}"), "listening (unix)");
    Ok(Listener::Unix(listener, SocketFile { path, id }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_listeners_are_flagged() {
        let public: SocketAddr = "192.0.2.1:7100".parse().unwrap_or_else(|_| unreachable!());
        let local: SocketAddr = "127.0.0.1:7100".parse().unwrap_or_else(|_| unreachable!());
        assert!(exposure(public, false, false).is_some());
        assert!(exposure(public, true, false).is_some());
        assert!(exposure(public, true, true).is_none());
        assert!(exposure(local, false, false).is_none());
    }
}
