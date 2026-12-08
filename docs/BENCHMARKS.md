# Benchmarks

Tutti against channels_redis 4.3 (`RedisChannelLayer`) and its pub/sub layer
(`RedisPubSubChannelLayer`). Reproduce with:

```sh
just redis          # Redis 7 on port 6380
just bench          # criterion benches, then the layer scenarios
just bench --quick  # a smoke run with small counts
```

`just bench` builds the release broker, runs the criterion benches, then
`bench/bench_layer.py`, which prints the tables below as Markdown.

## Setup

- Commit `ece4795`. Apple silicon, 10 CPUs, macOS 26.7, Python 3.13.12, Rust 1.99.
- Redis 7 in Docker on the same machine. The Tutti broker uses a Unix socket.
- Every layer has `capacity` 100,000. Each run starts from a fresh broker or an empty
  Redis database.
- The machine wasn't idle: load average 4 to 6 from other work during the run. Treat
  the numbers as comparisons between layers in one run, not as absolutes.

## Layer scenarios

### 1 and 4. send→receive latency (µs)

One sender and one receiver, a specific channel, each message received before the next
is sent. 20,000 messages after 2,000 warm-up messages.

| Layer | Payload | p50 | p99 | p99.9 |
|---|---|---:|---:|---:|
| tutti | 64 B | 72 | 149 | 355 |
| tutti | 1024 B | 71 | 133 | 164 |
| tutti | 16384 B | 106 | 198 | 268 |
| redis | 64 B | 1501 | 2701 | 7186 |
| redis | 1024 B | 1497 | 2747 | 7446 |
| redis | 16384 B | 1594 | 2939 | 7315 |
| redis-pubsub | 64 B | 248 | 443 | 1649 |
| redis-pubsub | 1024 B | 250 | 478 | 2286 |
| redis-pubsub | 16384 B | 292 | 614 | 1857 |

Tutti's median is about 20× lower than channels_redis and about 3.5× lower than
redis-pubsub.

### 2. Normal-channel throughput

4 producer processes and 4 consumer processes on one normal channel, 80,000 messages.
Messages per second counts unique messages, from the start signal until the last
consumer finishes.

| Layer | Messages/s | Duplicate deliveries |
|---|---:|---:|
| tutti | 20,885 | 0 |
| redis | 1,459 | 73,352 |
| redis-pubsub | n/a: no competing consumers | |

channels_redis delivered 73,352 duplicate messages on top of the 80,000 sent, when
several processes consume one normal channel. The single-process case has no
duplicates. This was measured, not diagnosed. Tutti delivers each message once.

### 3. group_send fan-out

One group of 1,000 or 10,000 member channels, spread evenly over 1, 4 or 16 processes.
One process sends 10 `group_send`s; the time runs until every member has every message.
CPU is the broker's (or Redis's) CPU time per delivery.

| Layer | Members | Processes | Deliveries/s | CPU µs per delivery | Lost |
|---|---:|---:|---:|---:|---:|
| tutti | 1,000 | 1 | 91,715 | 0.00 | 0 |
| tutti | 1,000 | 4 | 238,221 | 1.00 | 0 |
| tutti | 1,000 | 16 | 239,302 | 1.01 | 0 |
| tutti | 10,000 | 1 | 75,632 | 0.10 | 0 |
| tutti | 10,000 | 4 | 224,679 | 0.20 | 0 |
| tutti | 10,000 | 16 | 667,718 | 0.30 | 0 |
| redis | 1,000 | 1 | 32,839 | 0.94 | 0 |
| redis | 1,000 | 4 | 145,798 | 1.13 | 0 |
| redis | 1,000 | 16 | 118,129 | 1.87 | 0 |
| redis | 10,000 | 1 | 7,831 | 1.09 | 0 |
| redis | 10,000 | 4 | 75,145 | 0.56 | 0 |
| redis | 10,000 | 16 | 210,251 | 0.83 | 0 |
| redis-pubsub | 1,000 | 1 | 99,190 | 0.11 | 0 |
| redis-pubsub | 1,000 | 4 | 108,154 | 0.13 | 0 |
| redis-pubsub | 1,000 | 16 | 102,974 | 0.30 | 0 |
| redis-pubsub | 10,000 | 1 | 206,259 | 0.02 | 0 |
| redis-pubsub | 10,000 | 4 | 1,020,105 | 0.05 | 0 |
| redis-pubsub | 10,000 | 16 | 1,223,150 | 0.15 | 0 |

- Tutti is 1.6× to 10× faster than channels_redis.
- redis-pubsub is faster than Tutti at 10,000 members. Both decode once per receive, so
  every member gets its own copy. The difference is the wake-up: redis-pubsub puts the
  raw message in each member's `asyncio.Queue` on the event-loop thread, while Tutti
  wakes each waiting member from its Rust thread, with a GIL handoff and a
  `call_soon_threadsafe` per member.
- redis-pubsub is at most once: in an earlier run, one process missed messages and the
  bench waited for them, so members now give up after 10 s and count `Lost`.
- The broker's CPU time comes from `ps`, which counts in 10 ms steps. With 10,000
  deliveries, one step is 1 µs per delivery, so Tutti's 0.00 and 1.00 rows mean "under
  about 1 µs". The 10,000-member rows (100,000 deliveries) are more precise.

## Micro-benchmarks (criterion)

### Frame envelope: msgpack against a fixed binary layout (ADR-010)

A SEND frame, encode and decode, by payload size. Median time.

| Payload | msgpack encode | fixed encode | msgpack decode | fixed decode |
|---|---:|---:|---:|---:|
| 64 B | 56 ns | 39 ns | 57 ns | 44 ns |
| 1 KiB | 75 ns | 60 ns | 58 ns | 44 ns |
| 16 KiB | 430 ns | 388 ns | 58 ns | 44 ns |

The fixed layout saves 13 to 17 ns per frame. Against a 70 µs round trip that is about
0.02%, so the envelope stays msgpack (ADR-010).

### Broker group_send to 10,000 members

`State::group_send` with the members spread over 1, 4 or 16 processes, without I/O.

| Processes | Median |
|---:|---:|
| 1 | 734 µs |
| 4 | 739 µs |
| 16 | 806 µs |

About 75 ns per member, nearly flat in the number of processes: one DELIVER frame
per process carries every member's local id.

## Hot spots fixed in Phase 6

- A `receive` for a message already in the process's queue now completes at once, on
  the event loop, instead of a round trip through the Rust runtime thread. This raised
  fan-out deliveries per second about 2.5×, and lowered the latency median from about
  110 µs to 72 µs.

## Differences from the plan

The plan (§11) drives the scenarios through the test project's `bench` app and a
`tutti_load` command. `bench/bench_layer.py` calls the layers directly instead: the
scenarios measure the channel layer, and Django's request handling would only add
noise to every layer alike.
