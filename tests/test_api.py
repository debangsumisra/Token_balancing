import fakeredis
import httpx
import pytest

from app.config import Settings
from app.jobs import CELERY_QUEUE
from app.main import create_app


def make_settings(**kw):
    base = dict(
        redis_url="unused",
        llm_api_keys=["sk-a", "sk-b"],
        max_queue_depth=3,
        job_ttl_s=60,
        default_model="test-model",
    )
    base.update(kw)
    return Settings(**base)


@pytest.fixture
def redis():
    return fakeredis.FakeAsyncRedis()


async def _client(app):
    transport = httpx.ASGITransport(app=app)
    return httpx.AsyncClient(transport=transport, base_url="http://test")


@pytest.fixture
async def client(redis):
    async def dispatch(job_id):
        # Stand-in for Celery: push onto the same broker list Celery would use.
        await redis.rpush(CELERY_QUEUE, job_id)

    app = create_app(make_settings(), redis=redis, dispatch=dispatch)
    async with app.router.lifespan_context(app):
        async with await _client(app) as c:
            yield c


async def test_health(client):
    r = await client.get("/health")
    assert r.status_code == 200
    assert r.json()["redis"] == "up"


async def test_generate_returns_job_immediately(client):
    r = await client.post("/generate", json={"prompt": "hello"})
    assert r.status_code == 202
    body = r.json()
    assert body["status"] == "queued"
    assert body["queue_depth"] == 1
    assert body["stream_url"] == f"/stream/{body['job_id']}"

    job = (await client.get(body["status_url"])).json()
    assert job["status"] == "queued"
    assert job["model"] == "test-model"


async def test_unknown_job_404(client):
    assert (await client.get("/jobs/nope")).status_code == 404


async def test_validation(client):
    assert (await client.post("/generate", json={"prompt": ""})).status_code == 422
    assert (await client.post("/generate", json={"prompt": "x", "max_tokens": 0})).status_code == 422


async def test_backpressure_returns_503_when_queue_full(client):
    for _ in range(3):
        assert (await client.post("/generate", json={"prompt": "x"})).status_code == 202
    r = await client.post("/generate", json={"prompt": "x"})
    assert r.status_code == 503
    assert r.headers["retry-after"] == "5"


async def test_dispatch_failure_returns_503_and_cleans_up(redis):
    async def broken_dispatch(job_id):
        raise ConnectionError("broker down")

    app = create_app(make_settings(), redis=redis, dispatch=broken_dispatch)
    async with app.router.lifespan_context(app):
        async with await _client(app) as c:
            r = await c.post("/generate", json={"prompt": "x"})
    assert r.status_code == 503
    assert await redis.keys("llm:job:*") == []  # no orphaned job record


async def test_key_status_does_not_leak_secrets(client):
    r = await client.get("/keys/status")
    assert r.status_code == 200
    body = r.json()
    assert body["total"] == 2 and body["healthy"] == 2
    assert "sk-" not in r.text
