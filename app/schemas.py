from __future__ import annotations

from pydantic import BaseModel, Field

from app.jobs import JobStatus


class GenerateRequest(BaseModel):
    prompt: str = Field(..., min_length=1, max_length=32_000)
    model: str | None = None
    max_tokens: int = Field(512, ge=1, le=8192)


class JobAccepted(BaseModel):
    job_id: str
    status: JobStatus
    status_url: str
    stream_url: str  # served from Phase 4 (SSE)
    queue_depth: int


class JobView(BaseModel):
    job_id: str
    status: JobStatus
    model: str
    created_at: float
    result: str | None = None
    error: str | None = None


class KeyStatusView(BaseModel):
    key_id: str
    healthy: bool
    cooldown_remaining_s: float
    uses: int
    failures: int


class PoolStatus(BaseModel):
    total: int
    healthy: int
    keys: list[KeyStatusView]
