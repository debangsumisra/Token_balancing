import asyncio
import json

import fakeredis
import httpx

from app.config import Settings
from app.jobs import EVENTS_KEY, JobStore
from app.key_manager import RedisKeyManager
from app.main import create_app
from app.providers import FakeProvider
from app.streaming import sse_events
from app.worker import RetryPolicy, WorkerDeps, run_job


def parse_sse(chunks: list[str]) -> list[dict]:
    """Minimal SSE parser: returns [{id, event, data}] and skips comments/retry."""
    out = []
    for block in "".join(chunks).split("\n\n"):
        ev = {}
        for line in block.splitlines():
            if line.startswith(":") or line.startswith("retry:"):
                continue
            field, _, value = line.partition(": ")
            ev[field] = value
        if "event" in ev:
            ev["data"] = json.loads(ev["data"])
            out.append(ev)
    return out


async def setup(script):
    redis = fakeredis.FakeAsyncRedis()
    km = RedisKeyManager.from_key_list(redis, ["sk-a", "sk-b"])
    await km.register()

    async def no_sleep(_):
        pass

    deps = WorkerDeps(
        jobs=JobStore(redis),
        keys=km,
        provider=FakeProvider(latency_s=0, script=script),
        policy=RetryPolicy(),
        sleep=no_sleep,
    )
    job_id = (await deps.jobs.create("tell me a story please", "m", 50))["job_id"]
    return redis, deps, job_id


async def collect(jobs, job_id, **kw):
    return [chunk async for chunk in sse_events(jobs, job_id, block_ms=200, **kw)]


async def test_full_event_sequence():
    _, deps, job_id = await setup(["ok"])
    await run_job(job_id, deps)

    events = parse_sse(await collect(deps.jobs, job_id))
    types = [e["event"] for e in events]
    assert types[0:2] == ["status", "status"]  # queued, running
    assert types[-1] == "done"
    assert events[-1]["data"]["status"] == "succeeded"

    text = "".join(e["data"]["text"] for e in events if e["event"] == "token")
    job = await deps.jobs.get(job_id)
    assert text.strip() == job["result"]


async def test_consumer_sees_tokens_while_worker_is_running():
    """The real use case: the client connects BEFORE the job finishes."""
    _, deps, job_id = await setup(["ok"])
    deps.provider.latency_s = 0.2  # slow enough that streaming overlaps

    consumer = asyncio.create_task(collect(deps.jobs, job_id))
    await asyncio.sleep(0.05)
    await run_job(job_id, deps)
    events = parse_sse(await asyncio.wait_for(consumer, 5))

    assert events[-1]["event"] == "done"
    assert sum(e["event"] == "token" for e in events) > 3


async def test_retry_mid_stream_sends_reset():
    _, deps, job_id = await setup(["500mid", "ok"])
    assert await run_job(job_id, deps) == "succeeded"

    events = parse_sse(await collect(deps.jobs, job_id))
    types = [e["event"] for e in events]
    assert "reset" in types
    # The client keeps only tokens after the last reset; that must be the full answer.
    after_reset = events[len(types) - 1 - types[::-1].index("reset") + 1 :]
    text = "".join(e["data"]["text"] for e in after_reset if e["event"] == "token")
    assert text.strip() == (await deps.jobs.get(job_id))["result"]


async def test_resume_with_last_event_id_skips_seen_events():
    _, deps, job_id = await setup(["ok"])
    await run_job(job_id, deps)

    all_events = parse_sse(await collect(deps.jobs, job_id))
    resumed = parse_sse(await collect(deps.jobs, job_id, last_event_id=all_events[3]["id"]))

    assert [e["id"] for e in resumed] == [e["id"] for e in all_events[4:]]


async def test_expired_event_log_still_returns_result():
    redis, deps, job_id = await setup(["ok"])
    await run_job(job_id, deps)
    await redis.delete(EVENTS_KEY.format(job_id))

    events = parse_sse(await collect(deps.jobs, job_id))
    assert len(events) == 1
    assert events[0]["data"]["status"] == "succeeded"
    assert "story" in events[0]["data"]["result"]


async def test_failed_job_stream_ends_with_error():
    _, deps, job_id = await setup(["400"])
    await run_job(job_id, deps)
    events = parse_sse(await collect(deps.jobs, job_id))
    assert events[-1]["data"] == {"status": "failed", "error": "fake 400"}


async def test_http_stream_endpoint():
    redis, deps, job_id = await setup(["ok"])
    await run_job(job_id, deps)

    settings = Settings(redis_url="unused", llm_api_keys=["sk-a"], stream_block_ms=200)
    app = create_app(settings, redis=redis, dispatch=lambda _id: asyncio.sleep(0))
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
            r = await c.get(f"/stream/{job_id}")
            assert r.status_code == 200
            assert r.headers["content-type"].startswith("text/event-stream")
            assert parse_sse([r.text])[-1]["event"] == "done"

            assert (await c.get("/stream/nope")).status_code == 404
            assert (await c.get("/")).status_code == 200
