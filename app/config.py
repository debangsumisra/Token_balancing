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
    # While every key is cooling down, jobs are requeued until they have waited
    # MAX_WAIT_S in total (MAX_REQUEUES is only a safety net).
    max_wait_s: float = field(default_factory=lambda: float(os.getenv("MAX_WAIT_S", "300")))
    max_requeues: int = field(default_factory=lambda: int(os.getenv("MAX_REQUEUES", "100")))
    # How long one SSE read waits for new events before sending a keepalive.
    # Must stay well below the Redis socket timeout (see app/redis_client.py).
    stream_block_ms: int = field(default_factory=lambda: int(os.getenv("STREAM_BLOCK_MS", "10000")))
    redis_max_connections: int = field(
        default_factory=lambda: int(os.getenv("REDIS_MAX_CONNECTIONS", "1000"))
    )
    # Models clients may request. Empty = DEFAULT_MODEL plus FALLBACK_MODELS.
    allowed_models: list[str] = field(default_factory=lambda: _list("ALLOWED_MODELS"))

    def __post_init__(self):
        from app.redis_client import SOCKET_TIMEOUT_S

        if self.stream_block_ms / 1000 >= SOCKET_TIMEOUT_S * 0.8:
            raise ValueError(
                f"STREAM_BLOCK_MS={self.stream_block_ms} is too close to the Redis socket "
                f"timeout ({SOCKET_TIMEOUT_S}s); blocking reads would time out."
            )

    def models_allowed(self) -> set[str]:
        return set(self.allowed_models) or {self.default_model, *self.fallback_models}


def get_settings() -> Settings:
    return Settings()
