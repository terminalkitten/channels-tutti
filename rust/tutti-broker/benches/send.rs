#![expect(
    clippy::unwrap_used,
    reason = "panicking is how tests and benches fail"
)]

use std::hint::black_box;
use std::time::Duration;

use bytes::Bytes;
use criterion::{criterion_group, criterion_main, Criterion};
use tokio::sync::mpsc;
use tutti_broker::state::{Limits, State};
use tutti_broker::Fsync;

const TTL: Duration = Duration::from_secs(60);

fn send(c: &mut Criterion) {
    bench(c, "send", State::new(Limits::default()));
    let dir = tempfile::tempdir().unwrap();
    let state = State::open(Limits::default(), dir.path(), Fsync::Everysec, 64 << 20).unwrap();
    bench(c, "send_persist", state);
}

fn bench(c: &mut Criterion, name: &str, state: State) {
    let mut g = c.benchmark_group(name);
    let (tx, mut rx) = mpsc::channel(1 << 16);
    let (conn, _) = state.register("p0!".into(), None, tx).unwrap();
    let payload = Bytes::from(vec![7u8; 64]);
    let specific = "asgi.specific.p0!0123456789abcdef0123456789abcdef";

    g.bench_function("specific", |b| {
        b.iter(|| {
            state
                .send(black_box(specific).into(), TTL, &payload)
                .unwrap();
            rx.try_recv().unwrap();
        });
    });
    g.bench_function("normal_then_recv", |b| {
        b.iter(|| {
            state
                .send(black_box("asgi.worker").into(), TTL, &payload)
                .unwrap();
            state
                .recv(&conn, 1, black_box("asgi.worker").into())
                .unwrap();
        });
    });
    g.bench_function("normal_to_waiter", |b| {
        b.iter(|| {
            assert!(state
                .recv(&conn, 1, black_box("asgi.worker").into())
                .unwrap()
                .is_none());
            state
                .send(black_box("asgi.worker").into(), TTL, &payload)
                .unwrap();
            rx.try_recv().unwrap();
        });
    });
    g.finish();
}

criterion_group!(benches, send);
criterion_main!(benches);
