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
import random
import time

from celery import Celery
from celery.signals import worker_init, worker_process_shutdown
from app.redis_client import make_redis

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
    # Broker connections the API can use at once when publishing jobs
    # (default 10). Matches the API's dispatch thread pool.
    broker_pool_limit=64,
)


@worker_init.connect
def start_metrics_server(**_):
    from prometheus_client import CollectorRegistry, start_http_server

    port = int(os.getenv("WORKER_METRICS_PORT", "9100"))
    if os.getenv("PROMETHEUS_MULTIPROC_DIR"):
        from prometheus_client import multiprocess

        # The directory must exist, and be emptied of the previous run's files,
        # BEFORE Python starts: prometheus_client opens its files as soon as
        # app.metrics is imported, which is earlier than this hook runs. The
        # container command does that (see docker-compose.yml).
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
        redis = make_redis(settings.redis_url, max_connections=50)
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


def requeue_delay(soonest_key_s: float, retries: int, cap_s: float = 5.0) -> float:
    """Wait for the soonest key, plus random jitter that grows with each requeue.

    Without the jitter, every job that found all keys cooling wakes at the
    same instant, one wins the key and the rest collide again (thundering
    herd). Found in load testing: 17% of jobs gave up this way.
    """
    return soonest_key_s + random.uniform(0, min(cap_s, 0.5 * 2**retries))


@celery.task(name="llm.process_job", bind=True)
def process_job(self, job_id: str) -> str:
    loop, deps = _runtime()
    try:
        return loop.run_until_complete(run_job(job_id, deps))
    except RetryLater as e:
        # Give up on TIME waited, not on a requeue count: "5 requeues" means a
        # different wait depending on how short the cooldowns are.
        job = loop.run_until_complete(deps.jobs.get(job_id)) or {}
        waited = time.time() - float(job.get("created_at", time.time()))
        if waited >= settings.max_wait_s or self.request.retries >= settings.max_requeues:
            _fail(
                loop, deps, job_id,
                f"All API keys stayed rate-limited for {waited:.0f}s; gave up.",
            )
            return "failed"
        m.REQUEUES.labels(reason="keys_cooling").inc()
        loop.run_until_complete(deps.jobs.mark_queued(job_id, str(e)))
        delay = requeue_delay(e.delay_s, self.request.retries)
        log.info("job %s: %s; requeue %d in %.1fs", job_id, e, self.request.retries + 1, delay)
        raise self.retry(countdown=delay, max_retries=settings.max_requeues)
    except Exception as e:
        # Don't leave the job stuck in "running" if something unexpected breaks.
        log.exception("job %s crashed", job_id)
        try:
            _fail(loop, deps, job_id, f"Internal error: {type(e).__name__}")
        except Exception:
            log.exception("could not mark job %s failed", job_id)
        raise
