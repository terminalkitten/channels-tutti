"""Several OS processes on one broker: group fan-out and competing consumers."""

import asyncio
import json
import subprocess
import sys

from channels.exceptions import ChannelFull

from channels_tutti import TuttiLayer

PROCS = 4

WORKER = r"""
import asyncio, json, sys
from channels_tutti import TuttiLayer

def say(**kw):
    print(json.dumps(kw), flush=True)

async def fan_out(layer, idx, n):
    channel = await layer.new_channel()
    await layer.group_add("all", channel)
    say(ready=channel)
    await asyncio.get_running_loop().run_in_executor(None, sys.stdin.readline)
    async def receive_all():
        return [await layer.receive(channel) for _ in range(n * PROCS)]

    receiving = asyncio.ensure_future(receive_all())
    for i in range(n):
        await layer.group_send("all", {"type": "m", "from": idx, "i": i})
    got = await asyncio.wait_for(receiving, 30)
    try:
        extra = await asyncio.wait_for(layer.receive(channel), 0.5)
    except TimeoutError:
        extra = None
    say(got=[[m["from"], m["i"]] for m in got], extra=extra)

async def compete(layer, idx, n):
    await layer.new_channel()  # connected
    say(ready=idx)
    got = []
    while (m := await asyncio.wait_for(layer.receive("jobs"), 30))["type"] != "stop":
        got.append(m["i"])
    say(got=got)

mode, host, idx, n, PROCS = sys.argv[1], sys.argv[2], *map(int, sys.argv[3:])
layer = TuttiLayer(hosts=[host], capacity=10_000)
asyncio.run({"fan_out": fan_out, "compete": compete}[mode](layer, idx, n))
"""


def spawn(mode, broker, n):
    procs = [
        subprocess.Popen(  # noqa: S603
            [sys.executable, "-c", WORKER, mode, broker.host, str(i), str(n), str(PROCS)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        for i in range(PROCS)
    ]
    for p in procs:
        assert p.stdout is not None
        assert "ready" in json.loads(p.stdout.readline())
    return procs


def results(procs):
    out = []
    for p in procs:
        assert p.stdout is not None
        line = p.stdout.readline()
        assert p.wait(timeout=60) == 0
        out.append(json.loads(line))
    return out


def test_group_fan_out_across_processes(start_broker):
    broker, n = start_broker(), 200
    procs = spawn("fan_out", broker, n)
    for p in procs:
        assert p.stdin is not None
        p.stdin.write("go\n")
        p.stdin.flush()
    for r in results(procs):
        assert r["extra"] is None, "no duplicates"
        for sender in range(PROCS):
            mine = [i for frm, i in r["got"] if frm == sender]
            assert mine == list(range(n)), "every message, in send order"


async def test_competing_consumers_share_a_normal_channel(start_broker):
    broker, n = start_broker(), 2000
    procs = spawn("compete", broker, n)
    layer = TuttiLayer(hosts=[broker.host])

    async def send(message):
        while True:
            try:
                return await layer.send("jobs", message)
            except ChannelFull:
                await asyncio.sleep(0.001)

    for i in range(n):
        await send({"type": "job", "i": i})
    for _ in procs:
        await send({"type": "stop"})
    got = await asyncio.to_thread(results, procs)
    every = sorted(i for r in got for i in r["got"])
    assert every == list(range(n)), "each job exactly once"
    assert all(r["got"] for r in got), "every process took work"
