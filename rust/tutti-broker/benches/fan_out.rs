//! GROUP_SEND to 10 000 specific members spread over 1, 4 and 16 processes: bucketing
//! by process key and queuing one DELIVER per process.
#![allow(clippy::unwrap_used)]

use std::hint::black_box;
use std::time::Duration;

use bytes::Bytes;
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion};
use tokio::sync::mpsc;
use tutti_broker::state::{Limits, State};

fn fan_out(c: &mut Criterion) {
    let mut g = c.benchmark_group("group_send_10k");
    for procs in [1usize, 4, 16] {
        let state = State::new(Limits::default());
        let mut outboxes = Vec::new();
        let mut conns = Vec::new();
        for p in 0..procs {
            let (tx, rx) = mpsc::channel(1 << 16);
            let conn = state.register(format!("p{p}!"), tx).unwrap();
            outboxes.push(rx);
            conns.push(conn);
        }
        for m in 0..10_000 {
            let p = m % procs;
            state
                .group_add(&conns[p], "room", &format!("asgi.specific.p{p}!{m:016x}"))
                .unwrap();
        }
        let payload = Bytes::from(vec![7u8; 64]);
        g.bench_with_input(BenchmarkId::from_parameter(procs), &procs, |b, _| {
            b.iter(|| {
                state.group_send("room", Duration::from_secs(60), black_box(payload.clone()));
                for rx in &mut outboxes {
                    while rx.try_recv().is_ok() {}
                }
            });
        });
    }
    g.finish();
}

criterion_group!(benches, fan_out);
criterion_main!(benches);
