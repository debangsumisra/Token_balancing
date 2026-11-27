"""Server-Sent Events: turn a job's Redis Stream into an SSE response body.

Event types the client receives:
  status  {"status": "queued"|"running", ...}   job moved through its lifecycle
  token   {"text": "..."}                        next piece of the answer
  reset   {"model": "..."}                       a retry started: clear the text so far
  done    {"status": "succeeded"|"failed", ...}  last event; the stream closes

Every event carries `id:` (the Redis Stream ID). If the connection drops,
the browser's EventSource reconnects with a Last-Event-ID header and we
resume right after it, with nothing lost and nothing repeated.
"""

from __future__ import annotations

import json
from typing import AsyncIterator, Awaitable, Callable

from app.jobs import TERMINAL, JobStore

KEEPALIVE = ": keepalive\n\n"  # SSE comment line; stops proxies closing idle connections


def format_event(event_id: str | None, event_type: str, data: dict) -> str:
    head = f"id: {event_id}\n" if event_id else ""
    return f"{head}event: {event_type}\ndata: {json.dumps(data, separators=(',', ':'))}\n\n"


async def sse_events(
    jobs: JobStore,
    job_id: str,
    last_event_id: str | None = None,
    block_ms: int = 15_000,
    is_disconnected: Callable[[], Awaitable[bool]] | None = None,
) -> AsyncIterator[str]:
    yield "retry: 2000\n\n"  # tell EventSource to reconnect after 2s
    cursor = last_event_id or "0-0"

    while True:
        if is_disconnected is not None and await is_disconnected():
            return

        events = await jobs.read_events(job_id, cursor, block_ms=block_ms)

        if not events:
            job = await jobs.get(job_id)
            if job is None:
                yield format_event(None, "done", {"status": "failed", "error": "Job not found or expired"})
                return
            # Job finished long ago and its event log has expired: synthesize the ending.
            if job["status"] in TERMINAL and not await jobs.has_events(job_id):
                data = {"status": job["status"]}
                if job.get("result"):
                    data["result"] = job["result"]
                if job.get("error"):
                    data["error"] = job["error"]
                yield format_event(None, "done", data)
                return
            yield KEEPALIVE
            continue

        for event_id, fields in events:
            cursor = event_id
            event_type = fields.pop("type", "message")
            yield format_event(event_id, event_type, fields)
            if event_type == "done":
                return
