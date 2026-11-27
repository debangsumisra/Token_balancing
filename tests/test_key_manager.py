import asyncio
from collections import Counter

import fakeredis
import pytest

from app.key_manager import AllKeysExhaustedError, RedisKeyManager

KEYS = ["sk-alpha", "sk-bravo", "sk-charlie"]


@pytest.fixture
def server():
    return fakeredis.FakeServer()


def make_manager(server, keys=KEYS):
    """Each call simulates a separate process/worker with its own Redis connection."""
    return RedisKeyManager.from_key_list(fakeredis.FakeAsyncRedis(server=server), keys)


async def test_round_robin(server):
    km = make_manager(server)
    await km.register()
    picks = [(await km.acquire()).secret for _ in range(6)]
    assert picks == KEYS + KEYS


async def test_register_is_idempotent_across_processes(server):
    a, b = make_manager(server), make_manager(server)
    assert await a.register() == 3
    assert await b.register() == 0  # second process adds nothing
    assert len(await a.status()) == 3


async def test_failure_is_shared_between_workers(server):
    """The bug in the original in-memory App.py: worker B never heard about A's 429."""
    worker_a, worker_b = make_manager(server), make_manager(server)
    await worker_a.register()

    assert await worker_a.report_failure("key-1", cooldown_s=60)

    picks = {(await worker_b.acquire()).key_id for _ in range(10)}
    assert picks == {"key-0", "key-2"}


async def test_cooldown_expires(server):
    km = make_manager(server)
    await km.register()
    await km.report_failure("key-0", cooldown_s=0.2)
    assert "key-0" not in {(await km.acquire()).key_id for _ in range(4)}
    await asyncio.sleep(0.3)
    assert "key-0" in {(await km.acquire()).key_id for _ in range(3)}


async def test_all_exhausted_raises(server):
    km = make_manager(server)
    await km.register()
    for i in range(3):
        await km.report_failure(f"key-{i}", cooldown_s=60)
    with pytest.raises(AllKeysExhaustedError):
        await km.acquire()


async def test_shorter_retry_after_does_not_shorten_cooldown(server):
    km = make_manager(server)
    await km.register()
    await km.report_failure("key-0", cooldown_s=60)
    await km.report_failure("key-0", cooldown_s=1)
    st = {s.key_id: s for s in await km.status()}
    assert st["key-0"].cooldown_remaining_s > 50
    assert st["key-0"].failures == 2


async def test_unknown_key_failure_is_ignored(server):
    km = make_manager(server)
    await km.register()
    assert await km.report_failure("key-99") is False


async def test_concurrent_acquires_spread_evenly(server):
    """30 concurrent requests from 3 'workers' should hit each key exactly 10 times."""
    workers = [make_manager(server) for _ in range(3)]
    await workers[0].register()

    leases = await asyncio.gather(*(workers[i % 3].acquire() for i in range(30)))

    assert Counter(l.key_id for l in leases) == {"key-0": 10, "key-1": 10, "key-2": 10}
    assert sum(s.uses for s in await workers[0].status()) == 30


async def test_secrets_never_stored_in_redis(server):
    km = make_manager(server)
    await km.register()
    await km.acquire()
    await km.report_failure("key-0", 5)
    r = fakeredis.FakeAsyncRedis(server=server)
    dump = b""
    for k in await r.keys("*"):
        t = await r.type(k)
        if t == b"list":
            dump += b"".join(await r.lrange(k, 0, -1))
        elif t == b"hash":
            for f, v in (await r.hgetall(k)).items():
                dump += f + v
    assert b"sk-" not in dump


async def test_ring_rebuilds_itself_after_redis_loses_it(server):
    """Found during load testing: after FLUSHALL every acquire said 'all keys
    cooling down' and jobs were requeued for 60s until processes restarted."""
    km = make_manager(server)
    await km.register()
    await fakeredis.FakeAsyncRedis(server=server).flushall()

    lease = await km.acquire()
    assert lease.key_id == "key-0"
    assert len(await km.status()) == 3


def test_stream_block_must_stay_below_socket_timeout():
    from app.config import Settings

    with pytest.raises(ValueError):
        Settings(stream_block_ms=29_000)


def test_empty_pool_rejected(server):
    with pytest.raises(ValueError):
        make_manager(server, keys=[])
