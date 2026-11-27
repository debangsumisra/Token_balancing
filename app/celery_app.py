"""Celery wiring. The real logic lives in app/worker.py.

Run a worker:
    celery -A app.celery_app worker -Q llm --loglevel=info              # Linux/macOS/Docker
    celery -A app.celery_app worker -Q llm --loglevel=info --pool=solo  # Windows

Metrics: the worker serves Prometheus metrics on :WORKER_METRICS_PORT (9100).
With several worker processes, set PROMETHEUS_MULTIPROC_DIR so their numbers
are combined (docker-compose does this).
"""

from __future__ import annotations

import asyncio
import logging
import os
import shutil

from celery import Celery
from celery.signals import worker_init, worker_process_shutdown
from redis.asyncio import Redis

from app import metrics as m
from app.config import get_settings
from app.jobs import CELERY_QUEUE, JobStore
from app.key_manager import RedisKeyManager
from app.providers import build_provider
from app.worker import RetryLater, RetryPolicy, WorkerDeps, run_job

log = logging.getLogger(__name__)
settings = get_settings()

celery = Celery("sentinelai", broker=settings.redis_url)
celery.conf.update(
    task_default_queue=CELERY_QUEUE,
    task_serializer="json",
    accept_content=["json"],
    # Acknowledge only AFTER the task finishes, so a crashed worker's job is
    # redelivered instead of lost. run_job() is safe to run twice.
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    # LLM calls are slow: take one job at a time so a busy worker doesn't
    # hoard jobs that an idle worker could be running.
    worker_prefetch_multiplier=1,
    broker_connection_retry_on_startup=True,
)


@worker_init.connect
def start_metrics_server(**_):
    from prometheus_client import CollectorRegistry, start_http_server

    port = int(os.getenv("WORKER_METRICS_PORT", "9100"))
    mp_dir = os.getenv("PROMETHEUS_MULTIPROC_DIR")
    if mp_dir:
        from prometheus_client import multiprocess

        # Stale files from a previous run would add old counts to new ones.
        shutil.rmtree(mp_dir, ignore_errors=True)
        os.makedirs(mp_dir, exist_ok=True)
        registry = CollectorRegistry()
        multiprocess.MultiProcessCollector(registry)
        start_http_server(port, registry=registry)
    else:
        start_http_server(port)
    log.info("worker metrics on :%d", port)


@worker_process_shutdown.connect
def _mark_dead(pid=None, **_):
    if os.getenv("PROMETHEUS_MULTIPROC_DIR"):
        from prometheus_client import multiprocess

        multiprocess.mark_process_dead(pid or os.getpid())


# One event loop and one set of clients per worker process, created lazily
# (after Celery forks), then reused for every task that process runs.
_loop: asyncio.AbstractEventLoop | None = None
_deps: WorkerDeps | None = None


def _runtime() -> tuple[asyncio.AbstractEventLoop, WorkerDeps]:
    global _loop, _deps
    if _loop is None:
        if not settings.llm_api_keys:
            raise RuntimeError("LLM_API_KEYS is not set")
        loop = asyncio.new_event_loop()
        redis = Redis.from_url(settings.redis_url)
        keys = RedisKeyManager.from_key_list(redis, settings.llm_api_keys)
        loop.run_until_complete(keys.register())
        _deps = WorkerDeps(
            jobs=JobStore(redis, settings.max_queue_depth, settings.job_ttl_s),
            keys=keys,
            provider=build_provider(settings.provider),
            fallback_models=settings.fallback_models,
            policy=RetryPolicy(attempts_per_model=settings.attempts_per_model),
        )
        _loop = loop
    return _loop, _deps


def _fail(loop, deps: WorkerDeps, job_id: str, error: str) -> None:
    job = loop.run_until_complete(deps.jobs.get(job_id)) or {}
    loop.run_until_complete(deps.jobs.mark_failed(job_id, error))
    m.record_finished(job, "failed")


@celery.task(name="llm.process_job", bind=True)
def process_job(self, job_id: str) -> str:
    loop, deps = _runtime()
    try:
        return loop.run_until_complete(run_job(job_id, deps))
    except RetryLater as e:
        if self.request.retries >= settings.max_requeues:
            _fail(loop, deps, job_id, "All API keys stayed rate-limited; gave up.")
            return "failed"
        m.REQUEUES.labels(reason="keys_cooling").inc()
        loop.run_until_complete(deps.jobs.mark_queued(job_id, str(e)))
        log.info("job %s: %s (requeue %d)", job_id, e, self.request.retries + 1)
        raise self.retry(countdown=e.delay_s, max_retries=settings.max_requeues)
    except Exception as e:
        # Don't leave the job stuck in "running" if something unexpected breaks.
        log.exception("job %s crashed", job_id)
        try:
            _fail(loop, deps, job_id, f"Internal error: {type(e).__name__}")
        except Exception:
            log.exception("could not mark job %s failed", job_id)
        raise
