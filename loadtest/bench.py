"""Benchmark the gateway the way a real client uses it.

Each simulated user does:  POST /generate -> open /stream/{id} -> read until 'done'
and we time every step from the CLIENT's side:

  accept   POST /generate round trip (should stay fast however busy workers are)
  ttft     POST sent -> first token received over SSE
  e2e      POST sent -> 'done' event received

    python loadtest/bench.py --jobs 300 --concurrency 50 --label "3 workers"

Results are printed as a Markdown table and saved to loadtest/results/.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import time
from collections import Counter
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import httpx


@dataclass
class Sample:
    status: str = "unknown"  # succeeded | failed | rejected | error
    accept_s: float | None = None
    ttft_s: float | None = None
    e2e_s: float | None = None
    resets: int = 0
    model_used: str = ""
    error: str = ""


@dataclass
class Report:
    label: str
    jobs: int
    concurrency: int
    wall_s: float
    throughput_jobs_per_s: float
    succeeded: int
    failed: int
    rejected_503: int
    errors: int
    stream_resets: int
    fallbacks: int
    accept_ms: dict = field(default_factory=dict)
    accept_server_ms: dict = field(default_factory=dict)
    ttft_s: dict = field(default_factory=dict)
    e2e_s: dict = field(default_factory=dict)
    rate_limits_by_key: dict = field(default_factory=dict)
    top_errors: dict = field(default_factory=dict)


def pct(values: list[float], p: float) -> float | None:
    """Nearest-rank percentile."""
    if not values:
        return None
    v = sorted(values)
    k = max(0, min(len(v) - 1, int(round(p / 100 * len(v) + 0.5)) - 1))
    return v[k]


def summary(values: list[float], scale: float = 1.0, nd: int = 3) -> dict:
    return {
        f"p{p}": (round(pct(values, p) * scale, nd) if values else None) for p in (50, 95, 99)
    }


BUCKET_PREFIX = "http_request_duration_seconds_bucket{"


async def generate_buckets(client: httpx.AsyncClient) -> dict[float, float]:
    """Server-side histogram buckets for POST /generate, from /metrics."""
    out = {}
    try:
        for line in (await client.get("/metrics")).text.splitlines():
            if line.startswith(BUCKET_PREFIX) and 'method="POST"' in line and 'route="/generate"' in line:
                le = line.split('le="', 1)[1].split('"', 1)[0]
                out[float("inf") if le == "+Inf" else float(le)] = float(line.rsplit(" ", 1)[1])
    except Exception:
        pass
    return out


def bucket_quantiles(before: dict, after: dict) -> dict:
    """Upper-bound percentiles (ms) from the change in histogram buckets."""
    delta = {le: after[le] - before.get(le, 0.0) for le in after}
    total = delta.get(float("inf"), 0.0)
    res = {}
    for p in (50, 95, 99):
        target = total * p / 100
        le = next((b for b in sorted(delta) if delta[b] >= target), None) if total else None
        res[f"p{p}"] = None if le is None else ("> 2500" if le == float("inf") else f"<= {le * 1000:g}")
    return res


async def one_job(client: httpx.AsyncClient, prompt: str, default_model: str, timeout: float) -> Sample:
    s = Sample()
    t0 = time.perf_counter()
    try:
        r = await client.post("/generate", json={"prompt": prompt, "max_tokens": 64})
        s.accept_s = time.perf_counter() - t0
        if r.status_code == 503:
            s.status = "rejected"
            return s
        r.raise_for_status()
        stream_url = r.json()["stream_url"]

        async with client.stream("GET", stream_url, timeout=timeout) as resp:
            event = None
            async for line in resp.aiter_lines():
                if line.startswith("event: "):
                    event = line[7:]
                elif line.startswith("data: ") and event:
                    data = json.loads(line[6:])
                    if event == "token" and s.ttft_s is None:
                        s.ttft_s = time.perf_counter() - t0
                    elif event == "reset":
                        s.resets += 1
                    elif event == "done":
                        s.e2e_s = time.perf_counter() - t0
                        s.status = data.get("status", "unknown")
                        s.model_used = data.get("model_used", "")
                        return s
        s.status = "error"
        s.error = "stream ended without a done event"
    except Exception as e:
        s.status = "error"
        s.error = f"{type(e).__name__}: {e}"[:160]
    return s


async def run(args) -> Report:
    limits = httpx.Limits(max_connections=args.concurrency * 2, max_keepalive_connections=args.concurrency)
    async with httpx.AsyncClient(base_url=args.url, timeout=30, limits=limits) as client:
        (await client.get("/health")).raise_for_status()
        sem = asyncio.Semaphore(args.concurrency)
        buckets_before = await generate_buckets(client)

        async def guarded(i: int) -> Sample:
            async with sem:
                return await one_job(client, f"benchmark request {i}: {args.prompt}", args.model, args.timeout)

        start = time.perf_counter()
        samples = await asyncio.gather(*(guarded(i) for i in range(args.jobs)))
        wall = time.perf_counter() - start

        buckets_after = await generate_buckets(client)
        keys = {}
        try:
            for k in (await client.get("/keys/status")).json()["keys"]:
                keys[k["key_id"]] = k["failures"]
        except Exception:
            pass

    done = [s for s in samples if s.status in ("succeeded", "failed")]
    ok = [s for s in samples if s.status == "succeeded"]
    return Report(
        label=args.label,
        jobs=args.jobs,
        concurrency=args.concurrency,
        wall_s=round(wall, 2),
        throughput_jobs_per_s=round(len(done) / wall, 2) if wall else 0.0,
        succeeded=len(ok),
        failed=sum(s.status == "failed" for s in samples),
        rejected_503=sum(s.status == "rejected" for s in samples),
        errors=sum(s.status == "error" for s in samples),
        stream_resets=sum(s.resets for s in samples),
        fallbacks=sum(1 for s in ok if s.model_used and s.model_used != args.model),
        accept_ms=summary([s.accept_s for s in samples if s.accept_s is not None], 1000, 1),
        accept_server_ms=bucket_quantiles(buckets_before, buckets_after),
        ttft_s=summary([s.ttft_s for s in samples if s.ttft_s is not None]),
        e2e_s=summary([s.e2e_s for s in done if s.e2e_s is not None]),
        rate_limits_by_key=keys,
        top_errors=dict(Counter(s.error for s in samples if s.error).most_common(5)),
    )


def to_markdown(r: Report) -> str:
    def row(name, d, unit):
        return f"| {name} | {d['p50']} {unit} | {d['p95']} {unit} | {d['p99']} {unit} |"

    return "\n".join(
        [
            f"**{r.label}**: {r.jobs} jobs, concurrency {r.concurrency}, {r.wall_s}s wall clock, "
            f"**{r.throughput_jobs_per_s} jobs/s**",
            "",
            f"Succeeded {r.succeeded} | failed {r.failed} | rejected (503) {r.rejected_503} | "
            f"client errors {r.errors} | mid-stream resets {r.stream_resets} | fallbacks {r.fallbacks}",
            "",
            "| Measure | p50 | p95 | p99 |",
            "|---|---|---|---|",
            row("Accept, server-side (Prometheus histogram)", r.accept_server_ms, "ms"),
            row("Accept, client-side (incl. network + client)", r.accept_ms, "ms"),
            row("Time to first token", r.ttft_s, "s"),
            row("End to end", r.e2e_s, "s"),
        ]
        + ([""] + [f"- {n}x {e}" for e, n in r.top_errors.items()] if r.top_errors else [])
    )


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--url", default="http://localhost:8000")
    ap.add_argument("--jobs", type=int, default=200)
    ap.add_argument("--concurrency", type=int, default=50)
    ap.add_argument("--model", default="claude-opus-5-5", help="the server's DEFAULT_MODEL, to count fallbacks")
    ap.add_argument("--prompt", default="summarise the benefits of async job queues")
    ap.add_argument("--timeout", type=float, default=300.0, help="per-stream timeout, seconds")
    ap.add_argument("--label", default="run")
    args = ap.parse_args()

    report = asyncio.run(run(args))
    print(to_markdown(report))

    out_dir = Path(__file__).parent / "results"
    out_dir.mkdir(exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    slug = "".join(c if c.isalnum() else "-" for c in args.label.lower()).strip("-")
    path = out_dir / f"{stamp}-{slug}.json"
    path.write_text(json.dumps(asdict(report), indent=2), encoding="utf-8")
    print(f"\nsaved {path}")


if __name__ == "__main__":
    main()
