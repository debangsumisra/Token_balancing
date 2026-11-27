"""Job records in Redis. The queue itself is Celery's (broker list `llm`).

Lifecycle: queued -> running -> succeeded | failed
"""

from __future__ import annotations

import time
import uuid
from enum import Enum

from redis.asyncio import Redis

JOB_KEY = "llm:job:{}"
# Celery's Redis broker keeps each queue as a plain LIST named after the queue.
CELERY_QUEUE = "llm"


class JobStatus(str, Enum):
    queued = "queued"
    running = "running"
    succeeded = "succeeded"
    failed = "failed"


TERMINAL = {JobStatus.succeeded.value, JobStatus.failed.value}


class QueueFullError(RuntimeError):
    pass


def _decode(raw: dict) -> dict:
    return {
        (k.decode() if isinstance(k, bytes) else k): (v.decode() if isinstance(v, bytes) else v)
        for k, v in raw.items()
    }


class JobStore:
    def __init__(self, redis: Redis, max_queue_depth: int = 1000, ttl_s: int = 86400):
        self._redis = redis
        self._max = max_queue_depth
        self._ttl = ttl_s

    async def depth(self) -> int:
        """Jobs waiting in the broker (not yet picked up by a worker)."""
        return int(await self._redis.llen(CELERY_QUEUE))

    async def create(self, prompt: str, model: str, max_tokens: int) -> dict:
        # Soft limit: checked before dispatch, so N simultaneous requests can
        # overshoot by at most N. Reading the broker's own list means the
        # number can never drift out of sync (unlike a separate counter).
        if await self.depth() >= self._max:
            raise QueueFullError("Queue is full")
        job_id = uuid.uuid4().hex
        job = {
            "job_id": job_id,
            "status": JobStatus.queued.value,
            "model": model,
            "max_tokens": str(max_tokens),
            "prompt": prompt,
            "created_at": f"{time.time():.3f}",
            "attempts": "0",
        }
        key = JOB_KEY.format(job_id)
        pipe = self._redis.pipeline(transaction=True)
        pipe.hset(key, mapping=job)
        pipe.expire(key, self._ttl)
        await pipe.execute()
        return job

    async def get(self, job_id: str) -> dict | None:
        raw = await self._redis.hgetall(JOB_KEY.format(job_id))
        return _decode(raw) if raw else None

    async def delete(self, job_id: str) -> None:
        await self._redis.delete(JOB_KEY.format(job_id))

    async def _update(self, job_id: str, **fields) -> None:
        key = JOB_KEY.format(job_id)
        pipe = self._redis.pipeline(transaction=True)
        pipe.hset(key, mapping={k: str(v) for k, v in fields.items()})
        pipe.expire(key, self._ttl)
        await pipe.execute()

    async def mark_running(self, job_id: str) -> None:
        key = JOB_KEY.format(job_id)
        await self._redis.hincrby(key, "attempts", 1)
        await self._update(job_id, status=JobStatus.running.value, started_at=f"{time.time():.3f}")

    async def mark_queued(self, job_id: str) -> None:
        """Back in the queue (e.g. waiting for a key cooldown to end)."""
        await self._update(job_id, status=JobStatus.queued.value)

    async def mark_succeeded(self, job_id: str, **fields) -> None:
        await self._update(
            job_id, status=JobStatus.succeeded.value, finished_at=f"{time.time():.3f}", **fields
        )

    async def mark_failed(self, job_id: str, error: str, **fields) -> None:
        await self._update(
            job_id,
            status=JobStatus.failed.value,
            error=error,
            finished_at=f"{time.time():.3f}",
            **fields,
        )
