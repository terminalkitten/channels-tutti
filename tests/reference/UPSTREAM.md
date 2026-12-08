# Upstream: channels_redis test suite

The reference suite (PLAN.md §10.2) is channels_redis's own test suite, ported to run against
both tutti and channels_redis.

- Repo: https://github.com/django/channels_redis
- Tag: `4.3.0` (newest 4.x release tag)
- Commit: `84986055bbaaafd46a826ab750b28e9773c6da4d`
- Installed for the `[redis]` variants: channels-redis 4.3.0, redis-py 8.2.0, Redis 7

## How the port works

- `conftest.py` parametrizes every test that uses `make_layer` over `tutti` and `redis`
  (`channels_redis.core.RedisChannelLayer`). `test_pubsub.py` sets `BACKENDS` to add
  `redis-pubsub` (`channels_redis.pubsub.RedisPubSubChannelLayer`); the ported pubsub tests check
  generic layer behaviour, so they run against the core Redis layer too.
- `make_layer(**kwargs)` replaces upstream's `RedisChannelLayer(hosts=..., **kwargs)`. For
  `[tutti]` it is the `tutti_layer_factory` fixture from `tests/conftest.py`, which starts a broker
  with the same settings (capacity, expiry, group_expiry, channel_capacity, prefix: deviation #3).
  Upstream's `channel_layer` fixtures stay, built on `make_layer`. Replacing the construction
  this way doesn't count as an adaptation.
- `[redis]` runs only with `TUTTI_TEST_REDIS=1` (`just test-redis`), locally, not in CI. It uses
  `REDIS_URL` (default `redis://localhost:6380`, see `just redis`). Keys under the layer prefixes
  are deleted before and after each test.
- `@pytest.mark.asyncio` is dropped (asyncio_mode=auto). `async_timeout` is
  `asyncio`, whose `timeout` replaces the async-timeout package. `ChannelFull` comes from `channels.exceptions` (the class
  channels_redis re-exports). Ruff `noqa` comments keep two upstream constructs as they are.
- `@pytest.mark.deviation(N)` makes the `[tutti]` variant `xfail(strict=True, reason="deviation #N")`
  (PLAN.md §13).
- Upstream has no layer-level serialization round-trip tests (`test_serializers.py` tests the
  channels_redis serializer registry and classes), so there is no `test_serialization.py`.

Status values: `ported`, `ported (adapted: reason)`, `not applicable: reason`, `xfail: deviation #N`.

## tests/test_core.py → test_core.py

| File | Test | Status |
|---|---|---|
| test_core.py | `test_send_receive` | ported |
| test_core.py | `test_double_receive` | ported (adapted: `close_pools()` is called only if the layer has it; it is channels_redis's per-event-loop connection pool API) |
| test_core.py | `test_send_capacity` | ported |
| test_core.py | `test_send_specific_capacity` | ported |
| test_core.py | `test_process_local_send_receive` | ported |
| test_core.py | `test_multi_send_receive` | ported |
| test_core.py | `test_reject_bad_channel` | ported |
| test_core.py | `test_reject_bad_client_prefix` | xfail: deviation #8 (tutti raises `ValueError`, not `AssertionError`) |
| test_core.py | `test_groups_basic` | ported |
| test_core.py | `test_groups_channel_full` | ported |
| test_core.py | `test_groups_multiple_hosts` | ported (adapted: one host/broker instead of 10 Redis databases; sharding across Redis hosts is channels_redis-specific, the group assertions are unchanged) |
| test_core.py | `test_groups_same_prefix` | ported |
| test_core.py | `test_groups_multiple_hosts_performance` | ported (adapted: one host/broker instead of 10 Redis databases; same channel counts and timeouts) |
| test_core.py | `test_group_send_capacity` | xfail: deviation #1 (tutti drops the oldest message on a full specific channel, so the receiver gets messages 2-4, not 1-3) |
| test_core.py | `test_group_send_capacity_multiple_channels` | xfail: deviation #1 (same: drop-oldest in the receiving process instead of dropping the new message) |
| test_core.py | `test_repeated_group_send_with_async_to_sync` | ported |
| test_core.py | `test_receive_cancel` | ported (adapted: upstream's non-strict `xfail` (refs #348) removed; it passes on Redis 7 + redis-py 8 (upstream also built the layer without `hosts`, so it hit port 6379)) |
| test_core.py | `test_random_reset__channel_name` | ported |
| test_core.py | `test_random_reset__client_prefix` | ported (adapted: `client_prefix` is a channels_redis attribute, so the assertion compares the process part (up to `!`) of a `new_channel()` name from each layer) |
| test_core.py | `test_message_expiry__earliest_message_expires` | ported |
| test_core.py | `test_message_expiry__all_messages_under_expiration_time` | ported |
| test_core.py | `test_message_expiry__group_send` | ported |
| test_core.py | `test_message_expiry__group_send__one_channel_expires_message` | ported (adapted: upstream's non-strict `xfail` ("Fails with timeout", refs #348) removed; it passes on Redis 7 + redis-py 8) |
| test_core.py | `test_default_group_key_format` | not applicable: tests channels_redis's private `_group_key()` Redis key format |
| test_core.py | `test_custom_group_key_format` | not applicable: tests channels_redis's private `_group_key()` Redis key format |
| test_core.py | `test_receive_buffer_respects_capacity` | not applicable: tests channels_redis's private `receive_buffer` queue object (tutti's local queue is in Rust and covered by `tests/test_expiry_capacity.py`) |

## tests/test_pubsub.py → test_pubsub.py

| File | Test | Status |
|---|---|---|
| test_pubsub.py | `test_layer_close` | ported |
| test_pubsub.py | `test_send_receive` | ported |
| test_pubsub.py | `test_send_receive_sync` | ported |
| test_pubsub.py | `test_multi_send_receive` | ported |
| test_pubsub.py | `test_multi_send_receive_sync` | ported |
| test_pubsub.py | `test_groups_basic` | ported |
| test_pubsub.py | `test_groups_same_prefix` | ported |
| test_pubsub.py | `test_receive_on_non_owned_general_channel` | ported (adapted: sends and expects `{"type": "message.1"}` instead of the bare string `"message.1"`; the channel layer spec and the core Redis layer accept only dict messages) |
| test_pubsub.py | `test_random_reset__channel_name` | ported |
| test_pubsub.py | `test_loop_instance_channel_layer_reference` | not applicable: tests the pub/sub layer's private per-loop `_get_layer()` proxy |
| test_pubsub.py | `test_serialize` | not applicable: tests the exact msgpack bytes of the pub/sub layer's `serialize()` hook (tutti serializes in Rust, no hook: deviation #4) |
| test_pubsub.py | `test_deserialize` | not applicable: tests the pub/sub layer's `deserialize()` hook (tutti serializes in Rust, no hook: deviation #4) |
| test_pubsub.py | `test_multi_event_loop_garbage_collection` | not applicable: tests the pub/sub layer's private per-loop `_layers` dict |
| test_pubsub.py | `test_proxied_methods_coroutine_check` | ported |
| test_pubsub.py | `test_receive_hang` | ported |
| test_pubsub.py | `test_auto_reconnect` | not applicable: closes redis-py connections via private `_shards[0]._redis`; tutti's reconnect is covered by `tests/test_reconnect.py` |
| test_pubsub.py | `test_discard_before_add` | ported |

## tests/test_serializers.py

| File | Test | Status |
|---|---|---|
| test_serializers.py | `test_refuse_to_register_bad_serializers` | not applicable: tests channels_redis's serializer registry and serializer classes (tutti has no serializer hook: deviation #4) |
| test_serializers.py | `test_raise_error_for_unregistered_serializer` | not applicable: tests channels_redis's serializer registry and serializer classes (tutti has no serializer hook: deviation #4) |
| test_serializers.py | `test_register_custom_serializer` | not applicable: tests channels_redis's serializer registry and serializer classes (tutti has no serializer hook: deviation #4) |
| test_serializers.py | `test_serialize` | not applicable: tests channels_redis's serializer registry and serializer classes (tutti has no serializer hook: deviation #4) |
| test_serializers.py | `test_deserialize` | not applicable: tests channels_redis's serializer registry and serializer classes (tutti has no serializer hook: deviation #4) |
| test_serializers.py | `test_serialization_encrypted` | not applicable: tests channels_redis's serializer registry and serializer classes (tutti has no serializer hook: deviation #4) |

## tests/test_utils.py

| File | Test | Status |
|---|---|---|
| test_utils.py | `test_consistent_hash_result` | not applicable: tests `_consistent_hash`, used for sharding across Redis hosts |

## tests/test_sentinel.py

The whole file runs the core tests against Redis Sentinel (`master_name`/`sentinel_kwargs` hosts).
Every test name also appears in `test_core.py` above, where the generic version is ported.

| File | Test | Status |
|---|---|---|
| test_sentinel.py | `test_send_receive` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_double_receive` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_send_capacity` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_send_specific_capacity` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_process_local_send_receive` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_multi_send_receive` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_reject_bad_channel` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_reject_bad_client_prefix` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_groups_basic` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_groups_channel_full` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_groups_multiple_hosts` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_groups_same_prefix` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_groups_multiple_hosts_performance` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_group_send_capacity` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_group_send_capacity_multiple_channels` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_receive_cancel` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_random_reset__channel_name` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_random_reset__client_prefix` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_message_expiry__earliest_message_expires` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_message_expiry__all_messages_under_expiration_time` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_message_expiry__group_send` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_message_expiry__group_send__one_channel_expires_message` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_default_group_key_format` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_custom_group_key_format` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_receive_buffer_respects_capacity` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_serialize` | not applicable: Redis Sentinel |
| test_sentinel.py | `test_deserialize` | not applicable: Redis Sentinel |

## tests/test_pubsub_sentinel.py

The pub/sub tests against Redis Sentinel. Generic versions are ported from `test_pubsub.py` above.

| File | Test | Status |
|---|---|---|
| test_pubsub_sentinel.py | `test_send_receive` | not applicable: Redis Sentinel |
| test_pubsub_sentinel.py | `test_send_receive_sync` | not applicable: Redis Sentinel |
| test_pubsub_sentinel.py | `test_multi_send_receive` | not applicable: Redis Sentinel |
| test_pubsub_sentinel.py | `test_multi_send_receive_sync` | not applicable: Redis Sentinel |
| test_pubsub_sentinel.py | `test_groups_basic` | not applicable: Redis Sentinel |
| test_pubsub_sentinel.py | `test_groups_same_prefix` | not applicable: Redis Sentinel |
| test_pubsub_sentinel.py | `test_random_reset__channel_name` | not applicable: Redis Sentinel |
| test_pubsub_sentinel.py | `test_loop_instance_channel_layer_reference` | not applicable: Redis Sentinel |
| test_pubsub_sentinel.py | `test_serialize` | not applicable: Redis Sentinel |
| test_pubsub_sentinel.py | `test_deserialize` | not applicable: Redis Sentinel |
| test_pubsub_sentinel.py | `test_multi_event_loop_garbage_collection` | not applicable: Redis Sentinel |
| test_pubsub_sentinel.py | `test_receive_hang` | not applicable: Redis Sentinel |
| test_pubsub_sentinel.py | `test_auto_reconnect` | not applicable: Redis Sentinel |

## Counts

| Status | Tests |
|---|---|
| ported | 26 |
| ported (adapted) | 7 |
| xfail (deviation #1) | 2 |
| not applicable | 55 |
| **total** | **90** |
