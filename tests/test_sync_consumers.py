import asyncio
import contextlib
import gc
import os
import threading
import weakref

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


def test_short_lived_loops_leak_no_fds_or_loops(tutti_layer):
    loops = weakref.WeakSet()

    async def receive_waiting(i):
        loops.add(asyncio.get_running_loop())
        task = asyncio.ensure_future(tutti_layer.receive("worker"))
        await asyncio.sleep(0.001)
        if i % 3 == 0:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
            return
        await tutti_layer.send("worker", {"type": "m", "i": i})
        assert await task == {"type": "m", "i": i}

    asyncio.run(receive_waiting(1))  # connects
    fds = len(os.listdir("/dev/fd"))
    for i in range(200):
        if i % 2:
            async_to_sync(receive_waiting)(i)
        else:
            asyncio.run(receive_waiting(i))
    gc.collect()
    assert len(os.listdir("/dev/fd")) <= fds
    assert not list(loops)


class NoReaderLoop(asyncio.SelectorEventLoop):
    """Like Windows' proactor loop: no add_reader."""

    def add_reader(self, fd, callback, *args):
        raise NotImplementedError


def test_loops_without_add_reader_still_receive(tutti_layer):
    async def main():
        task = asyncio.ensure_future(tutti_layer.receive("worker"))
        await asyncio.sleep(0.001)
        await tutti_layer.send("worker", {"type": "m"})
        return await asyncio.wait_for(task, 5)

    loop = NoReaderLoop()
    try:
        assert loop.run_until_complete(main()) == {"type": "m"}
    finally:
        loop.close()
