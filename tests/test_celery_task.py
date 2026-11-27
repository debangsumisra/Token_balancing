"""The Celery wrapper: requeue when all keys are cooling down, give up after N tries.

These are plain (sync) tests because the task drives its own event loop.
"""

import asyncio
import time
from dataclasses import replace

import fakeredis
import pytest

import app.celery_app as ca
from app.jobs import JobStore
from app.key_manager import RedisKeyManager
from app.providers import FakeProvider
from app.worker import RetryPolicy, WorkerDeps


@pytest.fixture
def runtime(monkeypatch):
    loop = asyncio.new_event_loop()
    redis = fakeredis.FakeAsyncRedis()
    km = RedisKeyManager.from_key_list(redis, ["sk-a"])
    loop.run_until_complete(km.register())
    deps = WorkerDeps(
        jobs=JobStore(redis),
        keys=km,
        provider=FakeProvider(latency_s=0, script=[]),
        policy=RetryPolicy(),
    )
    monkeypatch.setattr(ca, "_runtime", lambda: (loop, deps))
    yield loop, deps
    loop.close()


def _job(loop, deps):
    return loop.run_until_complete(deps.jobs.create("hi", "m", 10))["job_id"]


def test_success(runtime):
    loop, deps = runtime
    deps.provider._script = ["ok"]
    job_id = _job(loop, deps)
    assert ca.process_job.apply(args=[job_id]).get() == "succeeded"


def test_requeues_while_keys_cool_then_gives_up(runtime, monkeypatch):
    """Eager mode runs each retry inline (ignoring countdown), so we can watch
    the whole chain: 1 real call -> 429 -> requeued MAX_REQUEUES times -> failed."""
    loop, deps = runtime
    monkeypatch.setattr(ca, "settings", replace(ca.settings, max_requeues=3))
    requeued = []
    real_mark_queued = deps.jobs.mark_queued

    async def spy(job_id, reason=""):
        requeued.append(job_id)
        await real_mark_queued(job_id, reason)

    deps.jobs.mark_queued = spy
    deps.provider._script = ["429"]
    job_id = _job(loop, deps)

    assert ca.process_job.apply(args=[job_id]).get() == "failed"
    assert len(requeued) == 3
    assert len(deps.provider.calls) == 1  # requeues never hammered the cooling key


def test_gives_up_after_max_requeues(runtime, monkeypatch):
    loop, deps = runtime
    # Settings is frozen, so swap in a copy with max_requeues=0.
    monkeypatch.setattr(ca, "settings", replace(ca.settings, max_requeues=0))
    deps.provider._script = ["429"]
    job_id = _job(loop, deps)

    assert ca.process_job.apply(args=[job_id]).get() == "failed"
    job = loop.run_until_complete(deps.jobs.get(job_id))
    assert "stayed rate-limited" in job["error"]


def test_requeue_delays_are_spread_out():
    """Thundering-herd fix: jobs requeued together must not all wake together."""
    delays = [ca.requeue_delay(3.0, retries=3) for _ in range(200)]
    assert min(delays) >= 3.0
    assert max(delays) - min(delays) > 2.0  # spread across the jitter window
    assert len({round(d, 2) for d in delays}) > 150


def test_gives_up_on_time_waited_not_requeue_count(runtime, monkeypatch):
    loop, deps = runtime
    monkeypatch.setattr(ca, "settings", replace(ca.settings, max_wait_s=60, max_requeues=100))
    deps.provider._script = ["429"]
    job_id = _job(loop, deps)
    # Pretend the job was submitted 2 minutes ago.
    loop.run_until_complete(deps.jobs._update(job_id, {"created_at": f"{time.time() - 120:.3f}"}))

    assert ca.process_job.apply(args=[job_id]).get() == "failed"
    assert "for 120s" in loop.run_until_complete(deps.jobs.get(job_id))["error"]


def test_unexpected_crash_marks_job_failed(runtime):
    loop, deps = runtime

    async def boom(**kw):
        raise KeyError("bug")

    deps.provider.complete = boom
    job_id = _job(loop, deps)

    with pytest.raises(KeyError):
        ca.process_job.apply(args=[job_id], throw=True)
    job = loop.run_until_complete(deps.jobs.get(job_id))
    assert job["status"] == "failed" and "KeyError" in job["error"]
