"""FastAPI front door for the async LLM gateway.

Run:  uvicorn app.main:app --reload
"""

from __future__ import annotations

import asyncio
import logging
import time
from contextlib import asynccontextmanager
from dataclasses import asdict
from pathlib import Path
from typing import AsyncIterator, Awaitable, Callable

from fastapi import FastAPI, Header, HTTPException, Request, status
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.asyncio import Redis

from app import api_metrics as am
from app import metrics as m
from app.config import Settings, get_settings
from app.jobs import JobStore, QueueFullError
from app.key_manager import RedisKeyManager
from app.schemas import GenerateRequest, JobAccepted, JobView, PoolStatus
from app.streaming import sse_events

log = logging.getLogger(__name__)
STATIC_DIR = Path(__file__).parent / "static"

Dispatch = Callable[[str], Awaitable[None]]


async def celery_dispatch(job_id: str) -> None:
    from app.celery_app import process_job

    # apply_async does blocking network I/O; keep it off the event loop.
    await asyncio.to_thread(process_job.apply_async, args=[job_id])


async def _count_stream(gen: AsyncIterator[str]) -> AsyncIterator[str]:
    am.ACTIVE_STREAMS.inc()
    try:
        async for chunk in gen:
            yield chunk
    finally:
        am.ACTIVE_STREAMS.dec()


def create_app(
    settings: Settings | None = None,
    redis: Redis | None = None,
    dispatch: Dispatch | None = None,
) -> FastAPI:
    """App factory. Tests inject fakeredis and a fake dispatch; production uses Celery."""
    settings = settings or get_settings()
    dispatch = dispatch or celery_dispatch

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

    app = FastAPI(title="SentinelAI Gateway", version="0.5.0", lifespan=lifespan)
    allowed_models = settings.models_allowed()

    @app.middleware("http")
    async def http_metrics(request: Request, call_next):
        start = time.perf_counter()
        response = await call_next(request)
        # Label by route TEMPLATE (/jobs/{job_id}), never the raw path, or every
        # job ID would become a new time series.
        route = request.scope.get("route")
        path = getattr(route, "path", "unmatched")
        if path != "/metrics":
            m.HTTP_REQUESTS.labels(request.method, path, str(response.status_code)).inc()
            m.HTTP_LATENCY.labels(request.method, path).observe(time.perf_counter() - start)
        return response

    @app.get("/metrics", include_in_schema=False)
    async def metrics(request: Request):
        """Prometheus scrape endpoint. Pool and queue gauges are read fresh from Redis."""
        try:
            am.QUEUE_DEPTH.set(await request.app.state.jobs.depth())
            km: RedisKeyManager | None = request.app.state.keys
            if km is not None:
                keys = await km.status()
                am.KEYS_TOTAL.set(len(keys))
                am.KEYS_HEALTHY.set(sum(k.healthy for k in keys))
                for k in keys:
                    am.KEY_COOLDOWN.labels(key_id=k.key_id).set(k.cooldown_remaining_s)
        except Exception:
            log.warning("could not refresh gauges from Redis", exc_info=True)
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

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
        model = body.model or settings.default_model
        if model not in allowed_models:
            # Also keeps the `model` metric label bounded.
            raise HTTPException(
                status_code=422, detail=f"Model not allowed. Choose one of: {sorted(allowed_models)}"
            )
        try:
            job = await jobs.create(body.prompt, model, body.max_tokens)
        except QueueFullError:
            # Backpressure: tell clients to retry later instead of piling up work.
            m.GENERATE_REJECTED.labels(reason="queue_full").inc()
            raise HTTPException(
                status_code=503, detail="Queue is full, retry later.", headers={"Retry-After": "5"}
            )
        job_id = job["job_id"]
        try:
            await dispatch(job_id)
        except Exception:
            log.exception("dispatch failed for job %s", job_id)
            m.GENERATE_REJECTED.labels(reason="broker_down").inc()
            await jobs.delete(job_id)
            raise HTTPException(
                status_code=503, detail="Job queue unavailable.", headers={"Retry-After": "5"}
            )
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
        return JobView.from_record(job)

    @app.get("/stream/{job_id}")
    async def stream(job_id: str, request: Request, last_event_id: str | None = Header(None)):
        """Live tokens for a job over Server-Sent Events. Safe to reconnect."""
        jobs: JobStore = request.app.state.jobs
        if await jobs.get(job_id) is None:
            raise HTTPException(status_code=404, detail="Job not found")
        return StreamingResponse(
            _count_stream(
                sse_events(
                    jobs,
                    job_id,
                    last_event_id=last_event_id,
                    block_ms=settings.stream_block_ms,
                    is_disconnected=request.is_disconnected,
                )
            ),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "X-Accel-Buffering": "no",  # stop nginx from buffering the stream
            },
        )

    @app.get("/", include_in_schema=False)
    async def demo_page():
        return FileResponse(STATIC_DIR / "index.html")

    @app.get("/keys/status", response_model=PoolStatus)
    async def key_status(request: Request):
        km: RedisKeyManager | None = request.app.state.keys
        if km is None:
            raise HTTPException(status_code=503, detail="No API keys configured (set LLM_API_KEYS).")
        keys = await km.status()
        return PoolStatus(
            total=len(keys), healthy=sum(k.healthy for k in keys), keys=[asdict(k) for k in keys]
        )

    return app


app = create_app()
