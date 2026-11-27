"""Job records and the work queue, both in Redis.

Phase 1 uses a plain Redis LIST as the queue. In Phase 3, Celery workers
replace the consumer side; `enqueue` is the only function that changes.
"""

from __future__ import annotations

import time
import uuid
from enum import Enum

from redis.asyncio import Redis

QUEUE_KEY = "llm:queue"
JOB_KEY = "llm:job:{}"

# Check the depth and push in one atomic step, so concurrent requests can't
# all see "999" and overshoot the limit.
# KEYS: [queue]  ARGV: [job_id, max_depth]  -> new depth, or -1 if full
_ENQUEUE_LUA = """
if redis.call('LLEN', KEYS[1]) >= tonumber(ARGV[2]) then
  return -1
end
return redis.call('RPUSH', KEYS[1], ARGV[1])
"""


class JobStatus(str, Enum):
    queued = "queued"
    running = "running"
    succeeded = "succeeded"
    failed = "failed"


class QueueFullError(RuntimeError):
    pass


class JobStore:
    def __init__(self, redis: Redis, max_queue_depth: int, ttl_s: int):
        self._redis = redis
        self._max = max_queue_depth
        self._ttl = ttl_s
        self._enqueue = redis.register_script(_ENQUEUE_LUA)

    async def create(self, prompt: str, model: str, max_tokens: int) -> dict:
        job_id = uuid.uuid4().hex
        job = {
            "job_id": job_id,
            "status": JobStatus.queued.value,
            "model": model,
            "max_tokens": str(max_tokens),
            "prompt": prompt,
            "created_at": f"{time.time():.3f}",
        }
        key = JOB_KEY.format(job_id)
        # Write the record before queueing it, so a worker never pops an ID
        # whose record doesn't exist yet.
        pipe = self._redis.pipeline(transaction=True)
        pipe.hset(key, mapping=job)
        pipe.expire(key, self._ttl)
        await pipe.execute()

        depth = await self._enqueue(keys=[QUEUE_KEY], args=[job_id, self._max])
        if depth == -1:
            await self._redis.delete(key)
            raise QueueFullError("Queue is full")
        return job

    async def get(self, job_id: str) -> dict | None:
        raw = await self._redis.hgetall(JOB_KEY.format(job_id))
        if not raw:
            return None
        return {
            (k.decode() if isinstance(k, bytes) else k): (v.decode() if isinstance(v, bytes) else v)
            for k, v in raw.items()
        }

    async def depth(self) -> int:
        return int(await self._redis.llen(QUEUE_KEY))

