import fakeredis
import pytest

from app.jobs import JobStore
from app.key_manager import RedisKeyManager
from app.providers import FakeProvider, RateLimited
from app.worker import RetryLater, RetryPolicy, WorkerDeps, run_job

KEYS = ["sk-alpha", "sk-bravo", "sk-charlie"]


async def make_deps(script, fallback_models=None, attempts=3, keys=KEYS):
    redis = fakeredis.FakeAsyncRedis()
    km = RedisKeyManager.from_key_list(redis, keys)
    await km.register()
    sleeps = []

    async def fake_sleep(s):
        sleeps.append(s)

    deps = WorkerDeps(
        jobs=JobStore(redis),
        keys=km,
        provider=FakeProvider(latency_s=0, script=script),
        fallback_models=fallback_models or [],
        policy=RetryPolicy(attempts_per_model=attempts),
        sleep=fake_sleep,
    )
    deps.sleeps = sleeps
    return deps


async def new_job(deps, model="primary"):
    return (await deps.jobs.create("hello world", model, 100))["job_id"]


async def test_happy_path():
    deps = await make_deps(["ok"])
    job_id = await new_job(deps)

    assert await run_job(job_id, deps) == "succeeded"
    job = await deps.jobs.get(job_id)
    assert job["status"] == "succeeded"
    assert "hello world" in job["result"]
    assert job["fallback"] == "0"
    assert job["input_tokens"] == "2"
    assert job["attempts"] == "1"


async def test_429_rotates_to_next_key_without_sleeping():
    deps = await make_deps(["429", "ok"])
    job_id = await new_job(deps)

    assert await run_job(job_id, deps) == "succeeded"
    used = [k for k, _ in deps.provider.calls]
    assert used == ["sk-alpha", "sk-bravo"]  # switched keys
    assert deps.sleeps == []  # and didn't wait
    status = {s.key_id: s for s in await deps.keys.status()}
    assert not status["key-0"].healthy  # alpha is cooling down for every worker
    assert (await deps.jobs.get(job_id))["rate_limits"] == "1"


async def test_transient_error_backs_off_then_succeeds():
    deps = await make_deps(["500", "500", "ok"])
    job_id = await new_job(deps)

    assert await run_job(job_id, deps) == "succeeded"
    assert len(deps.sleeps) == 2
    assert (await deps.jobs.get(job_id))["transient_errors"] == "2"


async def test_falls_back_to_next_model():
    deps = await make_deps(["500", "500", "ok"], fallback_models=["backup"], attempts=2)
    job_id = await new_job(deps)

    assert await run_job(job_id, deps) == "succeeded"
    assert [m for _, m in deps.provider.calls] == ["primary", "primary", "backup"]
    job = await deps.jobs.get(job_id)
    assert job["fallback"] == "1"
    assert job["model_used"] == "backup"


async def test_permanent_error_fails_immediately_no_fallback():
    deps = await make_deps(["400"], fallback_models=["backup"])
    job_id = await new_job(deps)

    assert await run_job(job_id, deps) == "failed"
    assert len(deps.provider.calls) == 1
    assert "fake 400" in (await deps.jobs.get(job_id))["error"]


async def test_all_models_exhausted_fails_with_reason():
    deps = await make_deps(["500"] * 4, fallback_models=["backup"], attempts=2)
    job_id = await new_job(deps)

    assert await run_job(job_id, deps) == "failed"
    assert "All models failed" in (await deps.jobs.get(job_id))["error"]


async def test_all_keys_cooling_down_hands_job_back_to_celery():
    deps = await make_deps(["429", "429", "429"])
    job_id = await new_job(deps)

    with pytest.raises(RetryLater) as exc:
        await run_job(job_id, deps)
    # FakeProvider sends Retry-After: 30, so the retry delay should match.
    assert 25 <= exc.value.delay_s <= 30


async def test_429s_do_not_use_up_model_attempts():
    """Two 429s with only 1 attempt per model still succeeds on the third key."""
    deps = await make_deps(["429", "429", "ok"], attempts=1)
    job_id = await new_job(deps)
    assert await run_job(job_id, deps) == "succeeded"


async def test_endless_zero_retry_after_does_not_loop_forever():
    """A provider that always says 'Retry-After: 0' must not spin the worker forever."""
    deps = await make_deps([])
    deps.policy.max_rate_limits_per_model = 5

    async def zero_retry_429(**kw):
        raise RateLimited("429", retry_after=0)

    deps.provider.complete = zero_retry_429
    job_id = await new_job(deps)
    assert await run_job(job_id, deps) == "failed"


async def test_redelivered_finished_job_is_not_rerun():
    """acks_late can deliver a job twice; the second run must be a no-op."""
    deps = await make_deps(["ok", "ok"])
    job_id = await new_job(deps)

    await run_job(job_id, deps)
    assert await run_job(job_id, deps) == "succeeded"
    assert len(deps.provider.calls) == 1


async def test_missing_job_is_skipped():
    deps = await make_deps(["ok"])
    assert await run_job("does-not-exist", deps) == "missing"
    assert deps.provider.calls == []
