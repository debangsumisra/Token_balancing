"""Checks that need a REAL Redis (fakeredis doesn't reproduce client timeouts).

    INTEGRATION_REDIS_URL=redis://localhost:6379/15 pytest tests/test_integration_redis.py

Skipped when INTEGRATION_REDIS_URL is not set. Uses its own keys and deletes them.
"""

import os
import time
import uuid

import pytest

from app.jobs import JobStore
from app.redis_client import make_redis

URL = os.getenv("INTEGRATION_REDIS_URL")
pytestmark = pytest.mark.skipif(not URL, reason="INTEGRATION_REDIS_URL not set")


async def test_long_blocking_read_does_not_time_out():
    """Regression: redis-py 8's default 5s socket timeout broke XREAD BLOCK 15000."""
    r = make_redis(URL, max_connections=5)
    jobs = JobStore(r)
    job_id = f"it-{uuid.uuid4().hex}"
    try:
        t = time.perf_counter()
        events = await jobs.read_events(job_id, block_ms=7000)
        assert events == []
        assert time.perf_counter() - t >= 6.5
    finally:
        await jobs.delete(job_id)
        await r.aclose()


async def test_more_waiting_readers_than_pool_size_queue_up_instead_of_failing():
    import asyncio

    r = make_redis(URL, max_connections=3)
    jobs = JobStore(r)
    ids = [f"it-{uuid.uuid4().hex}" for _ in range(8)]
    try:
        results = await asyncio.gather(*(jobs.read_events(i, block_ms=300) for i in ids))
        assert results == [[]] * 8
    finally:
        for i in ids:
            await jobs.delete(i)
        await r.aclose()
