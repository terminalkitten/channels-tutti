//! Prometheus metrics, served as text on `--metrics-listen` (any path, plain HTTP/1.1).

use std::fmt::Write as _;
use std::io;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tutti_protocol::op;

use crate::state::State;

pub struct Metrics {
    pub connections: AtomicI64,
    pub frames_in: [AtomicU64; 256],
    pub frames_out: [AtomicU64; 256],
    pub handshake_failures: AtomicU64,
    pub refused_connections: AtomicU64,
    pub dropped_capacity: AtomicU64,
    pub dropped_slow_consumer: AtomicU64,
    pub dropped_expired: AtomicU64,
    pub dropped_too_large: AtomicU64,
    pub dropped_grace: AtomicU64,
}

impl Default for Metrics {
    fn default() -> Self {
        Self {
            connections: AtomicI64::new(0),
            frames_in: [const { AtomicU64::new(0) }; 256],
            frames_out: [const { AtomicU64::new(0) }; 256],
            handshake_failures: AtomicU64::new(0),
            refused_connections: AtomicU64::new(0),
            dropped_capacity: AtomicU64::new(0),
            dropped_slow_consumer: AtomicU64::new(0),
            dropped_expired: AtomicU64::new(0),
            dropped_too_large: AtomicU64::new(0),
            dropped_grace: AtomicU64::new(0),
        }
    }
}

pub fn inc(counter: &AtomicU64) {
    counter.fetch_add(1, Ordering::Relaxed);
}

/// The metrics in Prometheus' text format.
pub fn render(state: &State) -> String {
    let m = &state.metrics;
    let load = |c: &AtomicU64| c.load(Ordering::Relaxed);
    let mut out = String::new();
    let mut metric = |name: &str, kind: &str, help: &str, samples: &[(String, u64)]| {
        let _ = writeln!(
            out,
            "# HELP tutti_{name} {help}\n# TYPE tutti_{name} {kind}"
        );
        for (labels, value) in samples {
            let _ = writeln!(out, "tutti_{name}{labels} {value}");
        }
    };
    let gauge = |v: usize| vec![(String::new(), v as u64)];
    let by_op = |frames: &[AtomicU64; 256]| -> Vec<(String, u64)> {
        (0..=255u8)
            .filter(|op| load(&frames[usize::from(*op)]) > 0)
            .map(|o| {
                (
                    format!("{{op=\"{}\"}}", op::name(o)),
                    load(&frames[usize::from(o)]),
                )
            })
            .collect()
    };
    let (channels, groups, queued_bytes) = state.sizes_for_metrics();
    let connections = u64::try_from(m.connections.load(Ordering::Relaxed)).unwrap_or(0);
    metric(
        "connections",
        "gauge",
        "Connected clients.",
        &[(String::new(), connections)],
    );
    metric(
        "frames_in_total",
        "counter",
        "Frames received, by opcode.",
        &by_op(&m.frames_in),
    );
    metric(
        "frames_out_total",
        "counter",
        "Frames sent, by opcode.",
        &by_op(&m.frames_out),
    );
    metric(
        "channels",
        "gauge",
        "Normal channels with messages or waiters.",
        &gauge(channels),
    );
    metric("groups", "gauge", "Groups with members.", &gauge(groups));
    metric(
        "queued_bytes",
        "gauge",
        "Bytes buffered in channels and grace buffers, with per-message overhead.",
        &gauge(queued_bytes),
    );
    metric(
        "dropped_total",
        "counter",
        "Messages dropped, by reason.",
        &[
            ("{reason=\"capacity\"}".into(), load(&m.dropped_capacity)),
            (
                "{reason=\"slow_consumer\"}".into(),
                load(&m.dropped_slow_consumer),
            ),
            ("{reason=\"expired\"}".into(), load(&m.dropped_expired)),
            ("{reason=\"too_large\"}".into(), load(&m.dropped_too_large)),
            ("{reason=\"grace\"}".into(), load(&m.dropped_grace)),
        ],
    );
    metric(
        "handshake_failures_total",
        "counter",
        "Connections refused during the handshake (TLS or HELLO).",
        &[(String::new(), load(&m.handshake_failures))],
    );
    metric(
        "refused_connections_total",
        "counter",
        "Connections closed at once because of --max-connections.",
        &[(String::new(), load(&m.refused_connections))],
    );
    out
}

/// Serves `render` to every request until `token` is cancelled.
pub async fn serve(listener: TcpListener, state: Arc<State>, token: CancellationToken) {
    loop {
        let accepted = tokio::select! {
            () = token.cancelled() => return,
            a = listener.accept() => a,
        };
        let Ok((mut stream, _)) = accepted else {
            continue;
        };
        let state = state.clone();
        tokio::spawn(async move {
            let _ = answer(&mut stream, &state).await;
        });
    }
}

async fn answer(stream: &mut tokio::net::TcpStream, state: &State) -> io::Result<()> {
    let mut buf = [0u8; 4096];
    let mut seen = 0;
    while seen < buf.len() {
        let n = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            stream.read(&mut buf[seen..]),
        )
        .await
        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
        if n == 0 {
            break;
        }
        seen += n;
        if buf[..seen].windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
    }
    let body = render(state);
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(body.as_bytes()).await?;
    stream.shutdown().await
}
