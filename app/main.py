"""FastAPI front door for the async LLM gateway.

Run:  uvicorn app.main:app --reload
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from dataclasses import asdict

from fastapi import FastAPI, HTTPException, Request, status
from fastapi.responses import JSONResponse
from redis.asyncio import Redis

from app.config import Settings, get_settings
from app.jobs import JobStore, QueueFullError
from app.key_manager import RedisKeyManager
from app.schemas import GenerateRequest, JobAccepted, JobView, PoolStatus


def create_app(settings: Settings | None = None, redis: Redis | None = None) -> FastAPI:
    """App factory. Tests pass a fakeredis client; production builds one from REDIS_URL."""
    settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        client = redis or Redis.from_url(settings.redis_url)
        app.state.redis = client
        app.state.jobs = JobStore(client, settings.max_queue_depth, settings.job_ttl_s)
        app.state.keys = None
        if settings.llm_api_keys:
            km = RedisKeyManager.from_key_list(client, settings.llm_api_keys)
            await km.register()
            app.state.keys = km
        try:
            yield
        finally:
            if redis is None:
                await client.aclose()

    app = FastAPI(title="SentinelAI Gateway", version="0.2.0", lifespan=lifespan)

    @app.get("/health")
    async def health(request: Request):
        try:
            await request.app.state.redis.ping()
        except Exception:
            return JSONResponse({"status": "degraded", "redis": "down"}, status_code=503)
        return {"status": "ok", "redis": "up"}

    @app.post("/generate", response_model=JobAccepted, status_code=status.HTTP_202_ACCEPTED)
    async def generate(body: GenerateRequest, request: Request):
        jobs: JobStore = request.app.state.jobs
        try:
            job = await jobs.create(body.prompt, body.model or settings.default_model, body.max_tokens)
        except QueueFullError:
            # Backpressure: tell clients to retry later instead of piling up work.
            raise HTTPException(
                status_code=503,
                detail="Queue is full, retry later.",
                headers={"Retry-After": "5"},
            )
        job_id = job["job_id"]
        return JobAccepted(
            job_id=job_id,
            status=job["status"],
            status_url=f"/jobs/{job_id}",
            stream_url=f"/stream/{job_id}",
            queue_depth=await jobs.depth(),
        )

    @app.get("/jobs/{job_id}", response_model=JobView)
    async def get_job(job_id: str, request: Request):
        job = await request.app.state.jobs.get(job_id)
        if job is None:
            raise HTTPException(status_code=404, detail="Job not found")
        return JobView(
            job_id=job["job_id"],
            status=job["status"],
            model=job["model"],
            created_at=float(job["created_at"]),
            result=job.get("result"),
            error=job.get("error"),
        )

    @app.get("/keys/status", response_model=PoolStatus)
    async def key_status(request: Request):
        km: RedisKeyManager | None = request.app.state.keys
        if km is None:
            raise HTTPException(status_code=503, detail="No API keys configured (set LLM_API_KEYS).")
        keys = await km.status()
        return PoolStatus(
            total=len(keys),
            healthy=sum(k.healthy for k in keys),
            keys=[asdict(k) for k in keys],
        )

    return app


app = create_app()
