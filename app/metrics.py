"""Prometheus metrics for the API and the workers.

Workers run as several processes (Celery prefork), so they use
prometheus_client's multiprocess mode: each process writes to files in
PROMETHEUS_MULTIPROC_DIR, and the worker's parent process serves the
combined numbers on :9100. The API is one process and serves /metrics.

Label values are kept low-cardinality on purpose: `model` is limited to the
allow-list in settings, and `key_id` is the small, fixed pool. Never put
job IDs or prompts in labels.
"""

from __future__ import annotations

import time

from prometheus_client import Counter, Histogram

from app.pricing import cost_usd

# Latency buckets sized for LLM calls: from 50 ms up to 5 minutes.
LLM_BUCKETS = (0.05, 0.1, 0.25, 0.5, 1, 2, 4, 8, 15, 30, 60, 120, 300)

# --------------------------------------------------------------------------- #
# Worker metrics
# --------------------------------------------------------------------------- #

JOBS = Counter("llm_jobs_total", "Jobs that reached a final state.", ["status", "model"])
JOB_DURATION = Histogram(
    "llm_job_duration_seconds",
    "From POST /generate to final state, including time spent queued.",
    ["status"],
    buckets=LLM_BUCKETS,
)
QUEUE_WAIT = Histogram(
    "llm_queue_wait_seconds", "From POST /generate until a worker starts the job.", buckets=LLM_BUCKETS
)
PROVIDER_LATENCY = Histogram(
    "llm_provider_request_seconds",
    "One call to the LLM provider.",
    ["model", "outcome"],  # outcome: ok | rate_limited | transient | permanent
    buckets=LLM_BUCKETS,
)
TTFT = Histogram(
    "llm_time_to_first_token_seconds",
    "From sending the provider request to receiving the first token.",
    ["model"],
    buckets=LLM_BUCKETS,
)
FALLBACKS = Counter(
    "llm_fallbacks_total", "Jobs answered by a fallback model.", ["from_model", "to_model"]
)
RATE_LIMITS = Counter("llm_rate_limits_total", "429 responses, per key.", ["key_id"])
PROVIDER_ERRORS = Counter("llm_provider_errors_total", "Provider errors.", ["kind"])
REQUEUES = Counter("llm_requeues_total", "Jobs sent back to the queue.", ["reason"])
TOKENS = Counter("llm_tokens_total", "Tokens processed.", ["model", "direction"])
COST = Counter("llm_cost_usd_total", "Estimated spend in USD (see app/pricing.py).", ["model"])


def record_finished(job: dict, status: str, model_used: str | None = None) -> None:
    JOBS.labels(status=status, model=model_used or job.get("model", "unknown")).inc()
    try:
        JOB_DURATION.labels(status=status).observe(time.time() - float(job["created_at"]))
    except (KeyError, ValueError):
        pass


def record_usage(model: str, input_tokens: int, output_tokens: int) -> None:
    TOKENS.labels(model=model, direction="input").inc(input_tokens)
    TOKENS.labels(model=model, direction="output").inc(output_tokens)
    cost = cost_usd(model, input_tokens, output_tokens)
    if cost is not None:
        COST.labels(model=model).inc(cost)


# --------------------------------------------------------------------------- #
# API metrics
# --------------------------------------------------------------------------- #

HTTP_REQUESTS = Counter(
    "http_requests_total", "HTTP requests.", ["method", "route", "status"]
)
HTTP_LATENCY = Histogram(
    "http_request_duration_seconds",
    "Time until response headers are sent (for /stream, that's time to open the stream).",
    ["method", "route"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5),
)
GENERATE_REJECTED = Counter(
    "llm_generate_rejected_total", "POST /generate requests turned away.", ["reason"]
)
