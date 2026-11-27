"""Settings read from environment variables (see .env.example)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field


@dataclass(frozen=True)
class Settings:
    redis_url: str = field(default_factory=lambda: os.getenv("REDIS_URL", "redis://localhost:6379/0"))
    # Comma-separated provider API keys. Never commit real keys.
    llm_api_keys: list[str] = field(
        default_factory=lambda: [k for k in os.getenv("LLM_API_KEYS", "").split(",") if k.strip()]
    )
    # Backpressure: reject new jobs with 503 once this many are waiting.
    max_queue_depth: int = field(default_factory=lambda: int(os.getenv("MAX_QUEUE_DEPTH", "1000")))
    # How long finished job records stay in Redis.
    job_ttl_s: int = field(default_factory=lambda: int(os.getenv("JOB_TTL_S", "86400")))
    default_model: str = field(default_factory=lambda: os.getenv("DEFAULT_MODEL", "default"))


def get_settings() -> Settings:
    return Settings()
