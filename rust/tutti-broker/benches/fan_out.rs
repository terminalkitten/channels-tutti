#![expect(
    clippy::unwrap_used,
    reason = "panicking is how tests and benches fail"
)]

use std::hint::black_box;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion};
use tokio::sync::mpsc;
use tutti_broker::state::{Conn, Limits, Out, State};

const TTL: Duration = Duration::from_secs(60);

fn connect(state: &State, procs: usize) -> (Vec<Arc<Conn>>, Vec<mpsc::Receiver<Out>>) {
    (0..procs)
        .map(|p| {
            let (tx, rx) = mpsc::channel(1 << 16);
            let (conn, _) = state.register(format!("p{p}!"), None, tx).unwrap();
            (conn, rx)
        })
        .unzip()
}

fn specific(conns: &[Arc<Conn>], m: usize) -> (usize, String) {
    let p = m % conns.len();
    (p, format!("asgi.specific.p{p}!{m:016x}"))
}

fn fan_out(c: &mut Criterion) {
    let payload = Bytes::from(vec![7u8; 64]);
    let mut g = c.benchmark_group("group_send_10k");
    for procs in [1usize, 4, 16] {
        let state = State::new(Limits::default());
        let (conns, mut outboxes) = connect(&state, procs);
        for m in 0..10_000 {
            let (p, channel) = specific(&conns, m);
            state.group_add(&conns[p], "room", &channel).unwrap();
        }
        g.bench_with_input(BenchmarkId::from_parameter(procs), &procs, |b, _| {
            b.iter(|| {
                state.group_send("room", TTL, black_box(&payload));
                for rx in &mut outboxes {
                    while rx.try_recv().is_ok() {}
                }
            });
        });
    }
    g.finish();

    // Normal members: each GROUP_SEND queues one message per channel, drained by RECV.
    let mut g = c.benchmark_group("group_send_normal");
    for members in [10usize, 1000] {
        let state = State::new(Limits::default());
        let (conns, _outboxes) = connect(&state, 1);
        let names: Vec<String> = (0..members).map(|m| format!("asgi.worker.{m}")).collect();
        for name in &names {
            state.group_add(&conns[0], "room", name).unwrap();
        }
        g.bench_with_input(BenchmarkId::from_parameter(members), &members, |b, _| {
            b.iter(|| {
                state.group_send("room", TTL, black_box(&payload));
                for name in &names {
                    state.recv(&conns[0], 1, name.clone()).unwrap().unwrap();
                }
            });
        });
    }
    g.finish();

    // A member leaves and joins between sends, as consumers come and go.
    let mut g = c.benchmark_group("group_churn_10k");
    let state = State::new(Limits::default());
    let (conns, mut outboxes) = connect(&state, 16);
    for m in 0..10_000 {
        let (p, channel) = specific(&conns, m);
        state.group_add(&conns[p], "room", &channel).unwrap();
    }
    let (p, channel) = specific(&conns, 0);
    g.bench_function("discard_add_send", |b| {
        b.iter(|| {
            state.group_discard(&conns[p], "room", &channel);
            state.group_add(&conns[p], "room", &channel).unwrap();
            state.group_send("room", TTL, black_box(&payload));
            for rx in &mut outboxes {
                while rx.try_recv().is_ok() {}
            }
        });
    });
    g.finish();
}

criterion_group!(benches, fan_out);
criterion_main!(benches);
