"""Job records and per-job event streams in Redis. The work queue is Celery's.

Lifecycle: queued -> running -> succeeded | failed

Every job also has a Redis Stream of events (status changes, tokens, done).
A Stream, not pub/sub, because pub/sub drops messages nobody is listening
for: a client that connects late would miss the first tokens. A Stream keeps
them, so clients can replay from the start or resume with Last-Event-ID.
"""

from __future__ import annotations

import time
import uuid
from enum import Enum

from redis.asyncio import Redis

JOB_KEY = "llm:job:{}"
EVENTS_KEY = "llm:events:{}"
# Celery's Redis broker keeps each queue as a plain LIST named after the queue.
CELERY_QUEUE = "llm"
# Upper bound on events per job (approximate trimming is O(1) in Redis).
MAX_EVENTS = 20_000


class JobStatus(str, Enum):
    queued = "queued"
    running = "running"
    succeeded = "succeeded"
    failed = "failed"


TERMINAL = {JobStatus.succeeded.value, JobStatus.failed.value}


class QueueFullError(RuntimeError):
    pass


def _s(v):
    return v.decode() if isinstance(v, bytes) else v


def _decode(raw: dict) -> dict:
    return {_s(k): _s(v) for k, v in raw.items()}


class JobStore:
    def __init__(self, redis: Redis, max_queue_depth: int = 1000, ttl_s: int = 86400):
        self._redis = redis
        self._max = max_queue_depth
        self._ttl = ttl_s

    # ------------------------------------------------------------------ queue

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
        pipe = self._redis.pipeline(transaction=True)
        pipe.hset(JOB_KEY.format(job_id), mapping=job)
        pipe.expire(JOB_KEY.format(job_id), self._ttl)
        self._xadd(pipe, job_id, {"type": "status", "status": "queued"})
        await pipe.execute()
        return job

    # ---------------------------------------------------------------- records

    async def get(self, job_id: str) -> dict | None:
        raw = await self._redis.hgetall(JOB_KEY.format(job_id))
        return _decode(raw) if raw else None

    async def delete(self, job_id: str) -> None:
        await self._redis.delete(JOB_KEY.format(job_id), EVENTS_KEY.format(job_id))

    def _xadd(self, pipe, job_id: str, event: dict) -> None:
        key = EVENTS_KEY.format(job_id)
        pipe.xadd(key, {k: str(v) for k, v in event.items()}, maxlen=MAX_EVENTS, approximate=True)
        pipe.expire(key, self._ttl)

    async def _update(self, job_id: str, fields: dict, event: dict | None = None) -> None:
        """Update the record and publish an event in ONE transaction, so a
        stream reader can never see 'done' before the result is stored."""
        key = JOB_KEY.format(job_id)
        pipe = self._redis.pipeline(transaction=True)
        pipe.hset(key, mapping={k: str(v) for k, v in fields.items()})
        pipe.expire(key, self._ttl)
        if event:
            self._xadd(pipe, job_id, event)
        await pipe.execute()

    async def mark_running(self, job_id: str) -> int:
        attempt = int(await self._redis.hincrby(JOB_KEY.format(job_id), "attempts", 1))
        await self._update(
            job_id,
            {"status": JobStatus.running.value, "started_at": f"{time.time():.3f}"},
            {"type": "status", "status": "running", "attempt": attempt},
        )
        return attempt

    async def mark_queued(self, job_id: str, reason: str = "") -> None:
        """Back in the queue (e.g. waiting for a key cooldown to end)."""
        await self._update(
            job_id,
            {"status": JobStatus.queued.value},
            {"type": "status", "status": "queued", "reason": reason},
        )

    async def mark_succeeded(self, job_id: str, **fields) -> None:
        await self._update(
            job_id,
            {"status": JobStatus.succeeded.value, "finished_at": f"{time.time():.3f}", **fields},
            {"type": "done", "status": "succeeded", "model_used": fields.get("model_used", "")},
        )

    async def mark_failed(self, job_id: str, error: str, **fields) -> None:
        await self._update(
            job_id,
            {
                "status": JobStatus.failed.value,
                "error": error,
                "finished_at": f"{time.time():.3f}",
                **fields,
            },
            {"type": "done", "status": "failed", "error": error},
        )

    # ----------------------------------------------------------------- events

    async def publish(self, job_id: str, event: dict) -> None:
        pipe = self._redis.pipeline(transaction=False)
        self._xadd(pipe, job_id, event)
        await pipe.execute()

    async def read_events(
        self, job_id: str, after_id: str = "0-0", block_ms: int | None = None
    ) -> list[tuple[str, dict]]:
        """Events after `after_id`, oldest first. Blocks up to block_ms for new ones."""
        resp = await self._redis.xread({EVENTS_KEY.format(job_id): after_id}, block=block_ms, count=500)
        if not resp:
            return []
        _, entries = resp[0]
        return [(_s(eid), _decode(fields)) for eid, fields in entries]

    async def has_events(self, job_id: str) -> bool:
        return bool(await self._redis.exists(EVENTS_KEY.format(job_id)))
