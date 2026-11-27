"""The job-processing logic, kept separate from Celery so it's easy to test.

For each job:
  for model in [requested model, *fallback models]:
      up to N attempts:
          lease a healthy key from the shared pool
          429           -> cooldown that key for everyone, try the next key now
          5xx / timeout -> exponential backoff with jitter, retry
          4xx / refusal -> fail the job immediately
      if this model kept failing -> fall back to the next model
  every key cooling down -> hand the job back to Celery to retry LATER,
                            freeing this worker instead of sleeping on it
"""

from __future__ import annotations

import asyncio
import random
import time
from dataclasses import dataclass, field

from app import metrics as m
from app.jobs import TERMINAL, JobStore
from app.key_manager import AllKeysExhaustedError, RedisKeyManager
from app.providers import PermanentError, Provider, RateLimited, TransientError


class RetryLater(Exception):
    """Every key is cooling down. Celery should re-queue the job after `delay_s`."""

    def __init__(self, delay_s: float):
        super().__init__(f"all keys cooling down, retry in {delay_s:.1f}s")
        self.delay_s = delay_s


@dataclass
class RetryPolicy:
    attempts_per_model: int = 3
    base_backoff_s: float = 0.5
    max_backoff_s: float = 10.0
    default_cooldown_s: float = 60.0  # when a 429 has no Retry-After
    max_rate_limits_per_model: int = 50

    def backoff(self, attempt: int) -> float:
        # "Full jitter": spreads retries out so workers don't retry in lockstep.
        return random.uniform(0, min(self.max_backoff_s, self.base_backoff_s * 2**attempt))


@dataclass
class WorkerDeps:
    jobs: JobStore
    keys: RedisKeyManager
    provider: Provider
    fallback_models: list[str] = field(default_factory=list)
    policy: RetryPolicy = field(default_factory=RetryPolicy)
    sleep: callable = asyncio.sleep  # injectable so tests don't actually wait


async def _next_cooldown_s(keys: RedisKeyManager, default: float) -> float:
    st = [s.cooldown_remaining_s for s in await keys.status() if not s.healthy]
    return max(1.0, min(st)) if st else default


async def run_job(job_id: str, deps: WorkerDeps) -> str:
    """Process one job. Returns the final status, or raises RetryLater."""
    job = await deps.jobs.get(job_id)
    if job is None:
        return "missing"  # expired, or deleted after a dispatch failure
    if job["status"] in TERMINAL:
        return job["status"]  # already done; Celery redelivered it (acks_late)

    attempt_no = await deps.jobs.mark_running(job_id)
    if attempt_no == 1:
        m.QUEUE_WAIT.observe(max(0.0, time.time() - float(job["created_at"])))

    requested = job["model"]
    chain = [requested] + [x for x in deps.fallback_models if x != requested]
    p = deps.policy
    rate_limits = transient = 0
    last_error = "unknown error"

    # Tokens go to the job's event stream as they arrive (read by /stream/{id}).
    # If an attempt dies mid-stream and we retry, the client already has half
    # an answer; a "reset" event tells it to throw that away first.
    streamed = False
    call_started = 0.0
    first_token_seen = False
    current_model = requested

    async def on_text(text: str) -> None:
        nonlocal streamed, first_token_seen
        if not first_token_seen:
            first_token_seen = True
            m.TTFT.labels(model=current_model).observe(time.perf_counter() - call_started)
        streamed = True
        await deps.jobs.publish(job_id, {"type": "token", "text": text})

    async def reset_if_needed(model: str) -> None:
        nonlocal streamed
        if streamed:
            await deps.jobs.publish(job_id, {"type": "reset", "model": model})
            streamed = False

    for model in chain:
        current_model = model
        # Only transient errors use up this model's attempts. A 429 is about the
        # KEY, not the model: it puts that key on cooldown, and once every key is
        # cooling down, acquire() raises and the job is requeued. The rate-limit
        # cap only guards against a provider that sends Retry-After: 0 forever.
        attempt = 0
        model_rate_limits = 0
        while attempt < p.attempts_per_model and model_rate_limits < p.max_rate_limits_per_model:
            try:
                lease = await deps.keys.acquire()
            except AllKeysExhaustedError:
                raise RetryLater(await _next_cooldown_s(deps.keys, p.default_cooldown_s))

            await reset_if_needed(model)
            call_started = time.perf_counter()
            first_token_seen = False

            def observe(outcome: str) -> None:
                m.PROVIDER_LATENCY.labels(model=model, outcome=outcome).observe(
                    time.perf_counter() - call_started
                )

            try:
                out = await deps.provider.complete(
                    api_key=lease.secret,
                    model=model,
                    prompt=job["prompt"],
                    max_tokens=int(job["max_tokens"]),
                    on_text=on_text,
                )
            except RateLimited as e:
                observe("rate_limited")
                m.RATE_LIMITS.labels(key_id=lease.key_id).inc()
                rate_limits += 1
                model_rate_limits += 1
                last_error = f"rate limited on {lease.key_id}"
                cooldown = e.retry_after if e.retry_after is not None else p.default_cooldown_s
                await deps.keys.report_failure(lease.key_id, cooldown)
                continue  # no sleep: a different key is probably fine
            except TransientError as e:
                observe("transient")
                m.PROVIDER_ERRORS.labels(kind="transient").inc()
                transient += 1
                last_error = str(e)
                await deps.sleep(p.backoff(attempt))
                attempt += 1
                continue
            except PermanentError as e:
                observe("permanent")
                m.PROVIDER_ERRORS.labels(kind="permanent").inc()
                await deps.jobs.mark_failed(
                    job_id, str(e), model_used=model, rate_limits=rate_limits, transient_errors=transient
                )
                m.record_finished(job, "failed", model)
                return "failed"

            observe("ok")
            m.record_usage(out.model, out.input_tokens, out.output_tokens)
            if model != requested:
                m.FALLBACKS.labels(from_model=requested, to_model=model).inc()
            await deps.jobs.mark_succeeded(
                job_id,
                result=out.text,
                model_used=out.model,
                fallback="1" if model != requested else "0",
                key_id=lease.key_id,
                input_tokens=out.input_tokens,
                output_tokens=out.output_tokens,
                stop_reason=out.stop_reason or "",
                rate_limits=rate_limits,
                transient_errors=transient,
            )
            m.record_finished(job, "succeeded", out.model)
            return "succeeded"

    await deps.jobs.mark_failed(
        job_id,
        f"All models failed. Last error: {last_error}",
        rate_limits=rate_limits,
        transient_errors=transient,
    )
    m.record_finished(job, "failed", requested)
    return "failed"
