import fakeredis
import httpx
import pytest
from prometheus_client import REGISTRY

from app.config import Settings
from app.jobs import CELERY_QUEUE, JobStore
from app.key_manager import RedisKeyManager
from app.main import create_app
from app.pricing import cost_usd
from app.providers import FakeProvider
from app.worker import RetryPolicy, WorkerDeps, run_job

OPUS = "claude-opus-5-5"
SONNET = "claude-sonnet-5-5"


def val(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0.0


async def deps_with(script, fallback_models=None):
    redis = fakeredis.FakeAsyncRedis()
    km = RedisKeyManager.from_key_list(redis, ["sk-a", "sk-b", "sk-c"])
    await km.register()

    async def no_sleep(_):
        pass

    return WorkerDeps(
        jobs=JobStore(redis),
        keys=km,
        provider=FakeProvider(latency_s=0, script=script),
        fallback_models=fallback_models or [],
        policy=RetryPolicy(attempts_per_model=1),
        sleep=no_sleep,
    )


def test_cost_math():
    # 1M input + 1M output on Opus 5.5 = $4 + $20
    assert cost_usd(OPUS, 1_000_000, 1_000_000) == pytest.approx(24.0)
    assert cost_usd("unknown-model", 10, 10) is None


async def test_success_records_jobs_tokens_cost_latency():
    deps = await deps_with(["ok"])
    job_id = (await deps.jobs.create("one two three", OPUS, 100))["job_id"]

    before = {
        "jobs": val("llm_jobs_total", status="succeeded", model=OPUS),
        "in": val("llm_tokens_total", model=OPUS, direction="input"),
        "cost": val("llm_cost_usd_total", model=OPUS),
        "dur": val("llm_job_duration_seconds_count", status="succeeded"),
        "ttft": val("llm_time_to_first_token_seconds_count", model=OPUS),
        "wait": val("llm_queue_wait_seconds_count"),
    }
    await run_job(job_id, deps)
    job = await deps.jobs.get(job_id)
    in_tok, out_tok = int(job["input_tokens"]), int(job["output_tokens"])

    assert val("llm_jobs_total", status="succeeded", model=OPUS) - before["jobs"] == 1
    assert val("llm_tokens_total", model=OPUS, direction="input") - before["in"] == in_tok
    assert val("llm_cost_usd_total", model=OPUS) - before["cost"] == pytest.approx(
        cost_usd(OPUS, in_tok, out_tok)
    )
    assert val("llm_job_duration_seconds_count", status="succeeded") - before["dur"] == 1
    assert val("llm_time_to_first_token_seconds_count", model=OPUS) - before["ttft"] == 1
    assert val("llm_queue_wait_seconds_count") - before["wait"] == 1


async def test_rate_limit_and_fallback_are_counted():
    deps = await deps_with(["429", "500", "ok"], fallback_models=[SONNET])
    job_id = (await deps.jobs.create("hi", OPUS, 10))["job_id"]

    rl = val("llm_rate_limits_total", key_id="key-0")
    fb = val("llm_fallbacks_total", from_model=OPUS, to_model=SONNET)
    tr = val("llm_provider_errors_total", kind="transient")

    assert await run_job(job_id, deps) == "succeeded"
    assert val("llm_rate_limits_total", key_id="key-0") - rl == 1
    assert val("llm_provider_errors_total", kind="transient") - tr == 1
    assert val("llm_fallbacks_total", from_model=OPUS, to_model=SONNET) - fb == 1


@pytest.fixture
async def client():
    redis = fakeredis.FakeAsyncRedis()
    settings = Settings(redis_url="unused", llm_api_keys=["sk-a", "sk-b"], default_model=OPUS)

    async def dispatch(job_id):
        await redis.rpush(CELERY_QUEUE, job_id)

    app = create_app(settings, redis=redis, dispatch=dispatch)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
            c.app = app
            yield c


async def test_metrics_endpoint_exposes_pool_and_queue(client):
    await client.post("/generate", json={"prompt": "x"})
    await client.post("/generate", json={"prompt": "y"})
    await client.app.state.keys.report_failure("key-1", 30)

    r = await client.get("/metrics")
    assert r.status_code == 200
    body = r.text
    assert "llm_queue_depth 2.0" in body
    assert "llm_keys_total 2.0" in body
    assert "llm_keys_healthy 1.0" in body
    assert 'llm_key_cooldown_seconds{key_id="key-1"}' in body


async def test_http_metrics_use_route_template_not_raw_path(client):
    job_id = (await client.post("/generate", json={"prompt": "x"})).json()["job_id"]
    await client.get(f"/jobs/{job_id}")

    body = (await client.get("/metrics")).text
    assert 'route="/jobs/{job_id}"' in body
    assert job_id not in body  # no per-job time series


async def test_unknown_model_rejected(client):
    r = await client.post("/generate", json={"prompt": "x", "model": "gpt-who-knows"})
    assert r.status_code == 422
