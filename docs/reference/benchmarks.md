---
title: Benchmarks
description: "Tutti against channels_redis and its pub/sub layer: latency, throughput and fan-out."
sidebar:
  order: 3
---

Tutti 0.1.0-rc.2 (pre-release build) against channels_redis 4.3: `RedisChannelLayer` (redis) and
`RedisPubSubChannelLayer` (redis-pubsub).

- Apple silicon, 10 CPUs, macOS 26.7, Python 3.13. Redis 7 in Docker on the same machine; the
  Tutti broker on a Unix socket.
- Every layer has `capacity` 100,000, and each scenario starts from an empty broker or database.

:::note
The machine had other work running (load average about 7). Compare layers within this run;
don't read the numbers as absolutes.
:::

:::tip[In short]
- **Latency:** Tutti's median is about 20× lower than redis and 3.5× lower than redis-pubsub.
- **Throughput:** 18,913 messages/s against 1,297 for redis, with no duplicate deliveries.
- **Fan-out:** 1.6× to 38× faster than redis, and faster than redis-pubsub in every row.
:::

## Latency

One sender and one receiver on a specific channel, each message received before the next is sent.
20,000 messages after 2,000 warm-up messages. Microseconds.

| Layer | Payload | p50 | p99 | p99.9 |
|---|---|---:|---:|---:|
| tutti | 64 B | 73 | 205 | 1,318 |
| tutti | 1 KiB | 77 | 219 | 805 |
| tutti | 16 KiB | 131 | 752 | 2,645 |
| redis | 64 B | 1,614 | 6,334 | 25,246 |
| redis | 1 KiB | 1,577 | 6,567 | 18,063 |
| redis | 16 KiB | 1,649 | 4,898 | 14,945 |
| redis-pubsub | 64 B | 268 | 492 | 2,129 |
| redis-pubsub | 1 KiB | 264 | 798 | 2,888 |
| redis-pubsub | 16 KiB | 300 | 1,562 | 4,282 |

Tutti's median is about 20× lower than redis and about 3.5× lower than redis-pubsub.

## Throughput

4 producer processes and 4 consumer processes on one normal channel, 80,000 messages. Messages
per second counts unique messages.

| Layer | Messages/s | Duplicate deliveries |
|---|---:|---:|
| tutti | 18,913 | 0 |
| redis | 1,297 | 72,907 |
| redis-pubsub | n/a: no competing consumers | |

With several consumers on one normal channel, channels_redis delivered many messages more than
once. Tutti delivers each message once.

## Group fan-out

One group of 1,000 or 10,000 member channels, spread evenly over 1, 4 or 16 processes. One process
sends 10 `group_send`s; the time runs until every member has every message.

| Layer | Members | Processes | Deliveries/s | Lost |
|---|---:|---:|---:|---:|
| tutti | 1,000 | 1 | 331,552 | 0 |
| tutti | 1,000 | 4 | 805,667 | 0 |
| tutti | 1,000 | 16 | 177,694 | 0 |
| tutti | 10,000 | 1 | 284,845 | 0 |
| tutti | 10,000 | 4 | 1,258,240 | 0 |
| tutti | 10,000 | 16 | 1,149,493 | 0 |
| redis | 1,000 | 1 | 30,153 | 0 |
| redis | 1,000 | 4 | 112,433 | 0 |
| redis | 1,000 | 16 | 108,246 | 0 |
| redis | 10,000 | 1 | 7,458 | 0 |
| redis | 10,000 | 4 | 74,473 | 0 |
| redis | 10,000 | 16 | 158,992 | 0 |
| redis-pubsub | 1,000 | 1 | 102,371 | 0 |
| redis-pubsub | 1,000 | 4 | 105,104 | 0 |
| redis-pubsub | 1,000 | 16 | 105,352 | 0 |
| redis-pubsub | 10,000 | 1 | 192,435 | 0 |
| redis-pubsub | 10,000 | 4 | 604,777 | 25,000 |
| redis-pubsub | 10,000 | 16 | 632,089 | 6,250 |

- Tutti is 1.6× to 38× faster than redis, and faster than redis-pubsub in every row.
- The 1,000-member, 16-process row varies a lot between runs for every layer: each process has
  only about 60 members, so start-up dominates.
- redis-pubsub is at most once: a process that isn't subscribed yet, or falls behind, misses
  messages. Members give up after 10 s and count them as lost.
- Tutti also delivers at most once, but keeps a disconnected process's messages for a short grace
  period and replays them when it reconnects.
