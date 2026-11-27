"""Settings read from environment variables (see .env.example)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _list(name: str, default: str = "") -> list[str]:
    return [x.strip() for x in os.getenv(name, default).split(",") if x.strip()]


@dataclass(frozen=True)
class Settings:
    redis_url: str = field(default_factory=lambda: os.getenv("REDIS_URL", "redis://localhost:6379/0"))
    # Comma-separated provider API keys. Never commit real keys.
    llm_api_keys: list[str] = field(default_factory=lambda: _list("LLM_API_KEYS"))
    # "fake" (free, simulated) or "anthropic" (real Claude calls).
    provider: str = field(default_factory=lambda: os.getenv("PROVIDER", "fake"))
    default_model: str = field(default_factory=lambda: os.getenv("DEFAULT_MODEL", "claude-opus-5-5"))
    # Tried in order when the requested model keeps failing. Empty = no fallback.
    fallback_models: list[str] = field(default_factory=lambda: _list("FALLBACK_MODELS"))
    # Backpressure: reject new jobs with 503 once this many are waiting.
    max_queue_depth: int = field(default_factory=lambda: int(os.getenv("MAX_QUEUE_DEPTH", "1000")))
    job_ttl_s: int = field(default_factory=lambda: int(os.getenv("JOB_TTL_S", "86400")))
    attempts_per_model: int = field(default_factory=lambda: int(os.getenv("ATTEMPTS_PER_MODEL", "3")))
    # How many times Celery re-queues a job while every key is cooling down.
    max_requeues: int = field(default_factory=lambda: int(os.getenv("MAX_REQUEUES", "5")))
    # How long one SSE read waits for new events before sending a keepalive.
    stream_block_ms: int = field(default_factory=lambda: int(os.getenv("STREAM_BLOCK_MS", "15000")))
    # Models clients may request. Empty = DEFAULT_MODEL plus FALLBACK_MODELS.
    allowed_models: list[str] = field(default_factory=lambda: _list("ALLOWED_MODELS"))

    def models_allowed(self) -> set[str]:
        return set(self.allowed_models) or {self.default_model, *self.fallback_models}


def get_settings() -> Settings:
    return Settings()
