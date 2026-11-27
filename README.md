# SentinelAI Gateway

An async LLM gateway. It accepts generation requests without waiting for the model, queues them, and has a pool of Celery workers process them across a set of provider API keys. A key that gets rate-limited (HTTP 429) is put on cooldown for **every** worker, not only the one that saw the error.

## Status

| Phase | Feature | Status |
|---|---|---|
| 1 | FastAPI front door: `POST /generate` returns a job ID straight away | ✅ |
| 2 | Redis-backed distributed key balancer (atomic Lua scripts) | ✅ |
| 3 | Celery workers, retries with backoff, model fallback, requeue on key exhaustion | ✅ |
| 4 | Token streaming over SSE (`/stream/{job_id}`), demo page at `/` | ✅ |
| 5 | Prometheus metrics, Grafana dashboard, alert rules | ✅ |
| 6 | Load test and benchmark results | ⏳ |

## Architecture

```
client ──POST /generate──▶ FastAPI ──apply_async──▶ Redis (Celery broker, queue "llm")
   ▲                          │                              │
   └──GET /jobs/{id}──────────┤                              ▼
                              │                    Celery workers (N processes)
                              │                              │
                              └──── Redis: job records ◀─────┤
                                    Redis: key ring  ◀───────┘  acquire / report 429
                                                             │
                                                             ▼
                                                  LLM provider (Anthropic / fake)
```

## How a worker handles one job

```
for model in [requested, *FALLBACK_MODELS]:
    429           -> put that key on cooldown for every worker, try the next key now (no sleep)
    5xx / timeout -> exponential backoff with full jitter, retry (uses up an attempt)
    4xx / refusal -> fail immediately; retrying won't help
    attempts used up -> fall back to the next model
all keys cooling -> requeue the job in Celery, delayed until the soonest key recovers
```

## Design decisions

- **The state that has to be shared lives in Redis.** The first version (`App.py`) kept key cooldowns in Python memory, so N workers meant N separate pools, each unaware of the others' 429s. `app/key_manager.py` moves that state into Redis.
- **Atomic operations.** Key selection and cooldown reporting are each one Lua script, so concurrent workers can't race on the rotation cursor.
- **One clock.** Cooldowns use Redis's `TIME`, so clock skew between hosts can't bring a key back early.
- **Secrets stay out of Redis.** Redis stores only key IDs (`key-0`, ...). A test checks this.
- **A 429 is about the key, not the model.** Rate limits don't use up a model's retry attempts. Only 5xx errors and timeouts do. (An early version got this wrong and failed jobs that only needed a cooldown; a test caught it.)
- **Never sleep through a cooldown.** When every key is cooling down, the worker hands the job back to Celery with a countdown and moves on, instead of blocking a worker slot.
- **Safe to run twice.** Workers acknowledge a task only after finishing it (`acks_late`), so a crashed worker's job gets redelivered. `run_job` skips jobs that are already finished, so redelivery can't bill a request twice.
- **One job per worker at a time.** `prefetch_multiplier=1` stops a busy worker from hoarding slow LLM jobs that idle workers could run.
- **Backpressure.** `/generate` returns `503` with `Retry-After` when the broker queue reaches `MAX_QUEUE_DEPTH`. The check reads Celery's own queue length, so it can't drift out of sync. It's a soft limit: N simultaneous requests can overshoot it by at most N.
- **Streaming that survives a reconnect.** Workers write every token to a per-job **Redis Stream**, and `/stream/{id}` serves it as Server-Sent Events. A Stream, not pub/sub: pub/sub drops messages nobody is listening for, so a client that connected late would lose the first tokens. Every SSE event carries the Stream ID, so a reconnecting `EventSource` sends `Last-Event-ID` and resumes exactly where it stopped.
- **Retries don't garble the stream.** If an attempt fails halfway through a response and the worker retries, it first sends a `reset` event so the client clears the partial text. The status update and the final `done` event are written in the same Redis transaction as the result, so a client can never get `done` before the result is saved.
- **Provider-neutral.** Workers talk to a `Provider` interface. `AnthropicProvider` uses the official SDK with its built-in retries off, so this gateway decides on rotation. `FakeProvider` simulates latency, 429s and 5xx errors for free.

## Observability

The API serves `/metrics`, and each worker container serves `:9100`. Prometheus finds every worker replica through Docker DNS, and Grafana loads the **SentinelAI Gateway** dashboard automatically.

| Metric | Type | What it answers |
|---|---|---|
| `llm_queue_depth` | gauge | Are workers keeping up? |
| `llm_job_duration_seconds` | histogram | p50/p95/p99 end-to-end latency, including queue wait |
| `llm_queue_wait_seconds` | histogram | How long jobs sit before a worker starts them |
| `llm_time_to_first_token_seconds` | histogram | How long before the user sees text |
| `llm_provider_request_seconds{model,outcome}` | histogram | Provider latency, split into ok / 429 / 5xx / 4xx |
| `llm_jobs_total{status,model}` | counter | Throughput and success rate |
| `llm_fallbacks_total{from_model,to_model}` | counter | Fallback rate |
| `llm_rate_limits_total{key_id}` | counter | Which keys hit their quota |
| `llm_keys_healthy` / `llm_key_cooldown_seconds` | gauge | Key pool health |
| `llm_tokens_total{model,direction}` | counter | Token throughput |
| `llm_cost_usd_total{model}` | counter | Estimated spend (prices in `app/pricing.py`) |
| `llm_requeues_total`, `llm_generate_rejected_total` | counter | Backpressure in action |

Useful queries:

```promql
# p95 end-to-end latency
histogram_quantile(0.95, sum by (le) (rate(llm_job_duration_seconds_bucket[5m])))
# fallback rate
sum(rate(llm_fallbacks_total[5m])) / sum(rate(llm_jobs_total{status="succeeded"}[5m]))
# spend per hour
sum(rate(llm_cost_usd_total[5m])) * 3600
```

**Alerts** (`monitoring/alerts.yml`): queue backlog, all keys cooling down, fallback rate > 20%, failure rate > 5%, p95 latency > 30s.

**Decisions:**
- **Workers use multiprocess mode.** Celery runs several processes per container. Each one writes its metrics to a shared directory, and the parent process serves the combined total.
- **Labels stay low-cardinality.** Routes are labeled by template (`/jobs/{job_id}`), never by raw path. Models are checked against an allow-list (`/generate` returns 422 for anything else), so a client can't create unlimited time series. A test confirms that job IDs never show up in `/metrics`.
- **The dashboard is code.** `monitoring/build_dashboard.py` generates the JSON. Headline numbers are stat tiles, trends are time series with one measure per panel, and red/amber/green is used only where a value has a good/bad meaning.

## Run it

**With Docker (recommended):**

```bash
docker compose up --build --scale worker=3
# API + demo page: http://localhost:8000    API docs: /docs
# Grafana:         http://localhost:3000    Prometheus: http://localhost:9090
```

By default this runs the **fake provider**: no API keys needed, no cost, and about 10% simulated 429s, so you can watch rotation working in `/keys/status`. For real Claude calls:

```bash
PROVIDER=anthropic LLM_API_KEYS=sk-ant-...,sk-ant-... docker compose up --build
```

**Without Docker** (Redis still has to run somewhere):

```bash
python -m venv .venv && .venv\Scripts\activate
pip install -r requirements.txt
uvicorn app.main:app --reload
celery -A app.celery_app worker -Q llm --loglevel=info --pool=solo   # --pool=solo on Windows
```

See `.env.example` for all settings.

## API

| Method | Path | Description |
|---|---|---|
| `POST` | `/generate` | `{prompt, model?, max_tokens?}` → `202` with `job_id`, or `503` if the queue is full or the broker is down |
| `GET` | `/stream/{job_id}` | Server-Sent Events: `status`, `token`, `reset`, `done`. Supports `Last-Event-ID` |
| `GET` | `/` | Demo page: type a prompt and watch the tokens stream in |
| `GET` | `/jobs/{job_id}` | Status, result, model used, whether a fallback ran, token counts, latency |
| `GET` | `/keys/status` | Health of each key: cooldown remaining, use count, failure count (no secrets) |
| `GET` | `/health` | Redis connectivity |

## Tests

```bash
pytest -q    # 45 tests, no Redis or Docker needed (uses fakeredis)
```

They cover:
- **Key balancer:** round-robin order, cooldowns shared between workers, even spread under concurrency, secrets never reaching Redis.
- **Worker:** 429 switches keys, 5xx backs off, model fallback, permanent errors, a redelivered job not running twice, a provider stuck sending `Retry-After: 0`.
- **Celery task:** requeue then give up, a crash marks the job failed.
- **Streaming:** live consumption while a worker runs, `reset` after a failure mid-stream, resuming with `Last-Event-ID`, an expired event log.
- **Metrics:** cost math, counters after success / 429 / fallback, `/metrics` gauges, no job IDs in labels.
- **API:** backpressure, broker down, unknown model rejected.
