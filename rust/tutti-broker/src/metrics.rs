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

/// Increments `counter`; the new total when it's worth a log line (1, 2, 4, 8, ...).
pub fn inc_sampled(counter: &AtomicU64) -> Option<u64> {
    let total = counter.fetch_add(1, Ordering::Relaxed) + 1;
    total.is_power_of_two().then_some(total)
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
    let crate::state::Sizes {
        channels,
        groups,
        queued_bytes,
    } = state.sizes();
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
    if let Some(p) = state.persist_stats() {
        let count = |c: &AtomicU64| vec![(String::new(), load(c))];
        metric(
            "persist_bytes_written_total",
            "counter",
            "Bytes written to the --persist log.",
            &count(&p.bytes_written),
        );
        metric(
            "persist_records_elided_total",
            "counter",
            "Log records never written: messages received before their write.",
            &count(&p.elided),
        );
        metric(
            "persist_pending_bytes",
            "gauge",
            "Payload bytes waiting for the log writer.",
            &gauge(p.pending.load(Ordering::Relaxed)),
        );
        metric(
            "persist_rejected_total",
            "counter",
            "SENDs refused because the log writer was too far behind.",
            &count(&p.rejected),
        );
        metric(
            "persist_snapshots_total",
            "counter",
            "Snapshots that replaced the log while running.",
            &count(&p.snapshots),
        );
        metric(
            "persist_write_errors_total",
            "counter",
            "Failed log writes.",
            &count(&p.write_errors),
        );
    }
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
        let mut stream = match accepted {
            Ok((stream, _)) => stream,
            Err(e) => {
                crate::server::accept_failed(e).await;
                continue;
            }
        };
        let state = state.clone();
        tokio::spawn(async move {
            let answered = answer(&mut stream, &state);
            let _ = tokio::time::timeout(std::time::Duration::from_secs(5), answered).await;
        });
    }
}

async fn answer(stream: &mut tokio::net::TcpStream, state: &State) -> io::Result<()> {
    let mut buf = [0u8; 4096];
    let mut seen = 0;
    while seen < buf.len() {
        let n = stream.read(&mut buf[seen..]).await?;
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn sampled_logs_start_with_the_first() {
        let c = AtomicU64::new(0);
        let logged: Vec<_> = (0..5).map(|_| inc_sampled(&c)).collect();
        assert_eq!(logged, [Some(1), Some(2), None, Some(4), None]);
    }

    #[tokio::test(start_paused = true)]
    async fn slow_scrapers_are_cut_off() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap_or_else(|_| unreachable!());
        let addr = listener.local_addr().unwrap_or_else(|_| unreachable!());
        let state = Arc::new(State::new(Default::default()));
        tokio::spawn(serve(listener, state, CancellationToken::new()));
        let stream = tokio::net::TcpStream::connect(addr)
            .await
            .unwrap_or_else(|_| unreachable!());
        let (mut read, mut write) = stream.into_split();
        tokio::spawn(async move {
            for _ in 0..100 {
                if write.write_all(b"x").await.is_err() {
                    return;
                }
                tokio::time::sleep(Duration::from_secs(4)).await;
            }
        });
        let mut buf = [0u8; 64];
        let closed = tokio::time::timeout(Duration::from_secs(10), read.read(&mut buf)).await;
        assert!(matches!(closed, Ok(Ok(0) | Err(_))), "{closed:?}");
    }
}
