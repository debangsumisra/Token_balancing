# SentinelAI Gateway

An async LLM gateway. It accepts generation requests without waiting for the model, queues them in Redis, and spreads the work across a pool of provider API keys. A key that gets rate-limited (HTTP 429) is put on cooldown for **every** process, not only the one that saw the error.

## Status

| Phase | Feature | Status |
|---|---|---|
| 1 | FastAPI front door: `POST /generate` returns a job ID straight away | ✅ |
| 2 | Redis-backed distributed key balancer (atomic Lua scripts) | ✅ |
| 3 | Celery workers, retries with backoff, model fallback | ⏳ |
| 4 | Token streaming over SSE (`/stream/{job_id}`) | ⏳ |
| 5 | Prometheus metrics and Grafana dashboard | ⏳ |
| 6 | Full docker-compose stack, load test, benchmark results | ⏳ |

## Architecture

```
client ──POST /generate──▶ FastAPI ──▶ Redis queue ──▶ workers (Phase 3)
                              │                           │
                              └──── Redis key ring ◀──────┘
                                    (shared cooldowns, usage counters)
```

## Design decisions

- **The state that has to be shared lives in Redis.** The first version (`App.py`) kept key cooldowns in Python memory. With N workers that means N separate pools, each unaware of the others' 429s. `app/key_manager.py` moves that state into Redis.
- **Atomic operations.** Key selection, cooldown reporting and the queue-depth check each run as a single Lua script. Concurrent workers can't race on the rotation cursor, and concurrent requests can't push the queue past its limit.
- **One clock.** Cooldowns use Redis's `TIME`, not each machine's clock, so clock skew between hosts can't bring a key back early.
- **Secrets stay out of Redis.** Redis stores only key IDs (`key-0`, `key-1`, ...). The secrets stay in process memory, loaded from the environment. A test checks this.
- **Backpressure.** When the queue reaches `MAX_QUEUE_DEPTH`, `/generate` returns `503` with a `Retry-After` header instead of accepting work it can't serve.
- **Cooldowns never get shorter.** If two workers report the same key with different `Retry-After` values, the longer one wins.

## Run it

```bash
python -m venv .venv
.venv\Scripts\activate          # Windows  (source .venv/bin/activate on macOS/Linux)
pip install -r requirements.txt

docker compose up -d redis       # needs Docker Desktop running
copy .env.example .env           # then add your keys
uvicorn app.main:app --reload    # docs at http://localhost:8000/docs
```

Set `LLM_API_KEYS` in your environment before starting. (The app reads environment variables; it doesn't load `.env` on its own yet.)

## API

| Method | Path | Description |
|---|---|---|
| `POST` | `/generate` | `{prompt, model?, max_tokens?}` → `202` with `job_id`, or `503` when the queue is full |
| `GET` | `/jobs/{job_id}` | Job status and result |
| `GET` | `/keys/status` | Health of each key: cooldown remaining, use count, failure count (no secrets) |
| `GET` | `/health` | Redis connectivity |

## Tests

```bash
pytest -q
```

The tests run against `fakeredis`, which executes the real Lua scripts, so no Redis server is needed. They cover round-robin order, cooldowns shared between workers, cooldown expiry, even spread under 30 concurrent requests, backpressure, and secrets never reaching Redis.
