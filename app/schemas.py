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
    attempts: int = 0
    result: str | None = None
    error: str | None = None
    model_used: str | None = None
    fallback: bool = False
    input_tokens: int | None = None
    output_tokens: int | None = None
    latency_s: float | None = None  # created -> finished, includes queue wait

    @classmethod
    def from_record(cls, r: dict) -> "JobView":
        def _int(k):
            return int(r[k]) if r.get(k) else None

        latency = None
        if r.get("finished_at"):
            latency = round(float(r["finished_at"]) - float(r["created_at"]), 3)
        return cls(
            job_id=r["job_id"],
            status=r["status"],
            model=r["model"],
            created_at=float(r["created_at"]),
            attempts=int(r.get("attempts", 0)),
            result=r.get("result"),
            error=r.get("error"),
            model_used=r.get("model_used"),
            fallback=r.get("fallback") == "1",
            input_tokens=_int("input_tokens"),
            output_tokens=_int("output_tokens"),
            latency_s=latency,
        )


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
