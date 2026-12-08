//! Listeners, the accept loops, the sweeper and graceful shutdown.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpListener;
#[cfg(unix)]
use tokio::net::UnixListener;
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::config::Config;
use crate::conn::{self, ConnOpts};
use crate::state::{Limits, State};

const SHUTDOWN_GRACE: Duration = Duration::from_secs(2);
const SWEEP_EVERY: Duration = Duration::from_secs(1);

enum Listener {
    Tcp(TcpListener, Option<TlsAcceptor>),
    #[cfg(unix)]
    Unix(UnixListener, PathBuf),
}

pub struct Server {
    state: Arc<State>,
    opts: Arc<ConnOpts>,
    listeners: Vec<Listener>,
    metrics: Option<TcpListener>,
}

fn invalid(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg)
}

impl Server {
    /// Binds every `--listen` address.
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
                if acceptor.is_none() && !addr.ip().is_loopback() {
                    tracing::warn!(
                        %addr,
                        "listening on a non-loopback address WITHOUT TLS: anyone who can \
                         reach it can read and send every message; use --tls-cert and \
                         --tls-client-ca"
                    );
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
            })),
            opts: Arc::new(ConnOpts {
                server_id,
                max_frame_length: config.max_frame_length,
                heartbeat_ms: config.heartbeat_ms,
                outbound_capacity: config.outbound_capacity,
            }),
            listeners,
            metrics,
        })
    }

    /// The metrics listener's address, if `--metrics-listen` is set.
    pub fn metrics_addr(&self) -> Option<SocketAddr> {
        self.metrics.as_ref().and_then(|l| l.local_addr().ok())
    }

    /// Bound TCP addresses (useful with port 0).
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
    /// and waits up to 2 s for connections to close.
    pub async fn run(self, shutdown: impl Future<Output = ()>) {
        let token = CancellationToken::new();
        let tracker = TaskTracker::new();
        #[cfg(unix)]
        let mut socket_paths = Vec::new();

        for listener in self.listeners {
            let (state, opts, token2, tasks) = (
                self.state.clone(),
                self.opts.clone(),
                token.clone(),
                tracker.clone(),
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
                                    let _ = stream.set_nodelay(true);
                                    let (state, opts, token) =
                                        (state.clone(), opts.clone(), token2.clone());
                                    let Some(tls) = tls.clone() else {
                                        tasks.spawn(conn::run(stream, state, opts, token));
                                        continue;
                                    };
                                    tasks.spawn(async move {
                                        let handshake = tokio::time::timeout(
                                            conn::HELLO_TIMEOUT,
                                            tls.accept(stream),
                                        );
                                        match handshake.await {
                                            Ok(Ok(stream)) => {
                                                conn::run(stream, state, opts, token).await;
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
                                    tasks.spawn(conn::run(
                                        stream,
                                        state.clone(),
                                        opts.clone(),
                                        token2.clone(),
                                    ));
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
        for path in socket_paths {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Accept errors (e.g. out of file descriptors) are transient: log and back off briefly.
async fn accept_failed(e: io::Error) {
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
    use std::os::unix::fs::{FileTypeExt, PermissionsExt};

    // Remove a stale socket from a previous run, but never a regular file.
    match std::fs::symlink_metadata(&path) {
        Ok(meta) if meta.file_type().is_socket() => std::fs::remove_file(&path)?,
        Ok(_) => {
            return Err(invalid(format!(
                "{} exists and isn't a socket",
                path.display()
            )))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    let listener = UnixListener::bind(&path)?;
    // ponytail: the socket exists with umask permissions until this chmod; bind inside a
    // private directory if that window matters (Phase 5).
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode))?;
    tracing::info!(path = %path.display(), mode = format!("{mode:o}"), "listening (unix)");
    Ok(Listener::Unix(listener, path))
}
