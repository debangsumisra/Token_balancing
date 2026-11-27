import fakeredis
import httpx
import pytest

from app.config import Settings
from app.main import create_app


@pytest.fixture
async def client():
    settings = Settings(
        redis_url="unused",
        llm_api_keys=["sk-a", "sk-b"],
        max_queue_depth=3,
        job_ttl_s=60,
        default_model="test-model",
    )
    app = create_app(settings, redis=fakeredis.FakeAsyncRedis())
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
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


async def test_key_status_does_not_leak_secrets(client):
    r = await client.get("/keys/status")
    assert r.status_code == 200
    body = r.json()
    assert body["total"] == 2 and body["healthy"] == 2
    assert "sk-" not in r.text
