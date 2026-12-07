"""async_to_sync paths: the layer works from any thread and any event loop."""

import asyncio
import threading

from asgiref.sync import async_to_sync


def test_sends_from_many_threads(tutti_layer):
    def send(n):
        for i in range(20):
            async_to_sync(tutti_layer.send)("worker", {"type": "m", "n": n, "i": i})

    threads = [threading.Thread(target=send, args=(n,)) for n in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    async def drain():
        return [await tutti_layer.receive("worker") for _ in range(80)]

    got = asyncio.run(drain())
    for n in range(4):
        assert [m["i"] for m in got if m["n"] == n] == list(range(20)), "per-sender order"


def test_each_call_on_a_new_loop(tutti_layer):
    channel = async_to_sync(tutti_layer.new_channel)()
    async_to_sync(tutti_layer.group_add)("room", channel)
    for i in range(3):
        async_to_sync(tutti_layer.group_send)("room", {"type": "m", "i": i})
        assert async_to_sync(tutti_layer.receive)(channel) == {"type": "m", "i": i}


def test_receive_on_one_thread_while_another_sends(tutti_layer):
    channel = async_to_sync(tutti_layer.new_channel)()
    got = []
    receiver = threading.Thread(
        target=lambda: got.append(async_to_sync(tutti_layer.receive)(channel))
    )
    receiver.start()
    async_to_sync(tutti_layer.send)(channel, {"type": "m"})
    receiver.join(timeout=5)
    assert got == [{"type": "m"}]
