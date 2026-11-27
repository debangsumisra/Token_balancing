"""Generates the Grafana dashboard JSON (dashboard as code).

    python monitoring/build_dashboard.py

Layout rules:
- Headline numbers are stat tiles, not charts. Trends are time series.
- One measure per panel: never two y-axes on one chart.
- Red/amber/green only where the value has a good/bad meaning (thresholds,
  job status). Identity series (models, keys) use the default palette.
"""

from __future__ import annotations

import json
from pathlib import Path

DS = {"type": "prometheus", "uid": "prometheus"}
OUT = Path(__file__).parent / "grafana" / "dashboards" / "sentinelai.json"

_next_id = iter(range(1, 1000))


def target(expr: str, legend: str = "", ref: str = "A") -> dict:
    return {"datasource": DS, "expr": expr, "legendFormat": legend, "refId": ref}


def stat(title, expr, x, unit="none", thresholds=None, decimals=None, desc=""):
    steps = thresholds or [{"color": "text", "value": None}]
    return {
        "id": next(_next_id),
        "type": "stat",
        "title": title,
        "description": desc,
        "datasource": DS,
        "gridPos": {"h": 4, "w": 4, "x": x, "y": 0},
        "targets": [target(expr)],
        "fieldConfig": {
            "defaults": {
                "unit": unit,
                "decimals": decimals,
                "thresholds": {"mode": "absolute", "steps": steps},
                "color": {"mode": "thresholds"},
            },
            "overrides": [],
        },
        "options": {
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
            "colorMode": "value",
            "graphMode": "area",
            "textMode": "value",
            "justifyMode": "center",
        },
    }


def ts(title, targets, x, y, w=12, unit="none", desc="", overrides=None, stack=False):
    return {
        "id": next(_next_id),
        "type": "timeseries",
        "title": title,
        "description": desc,
        "datasource": DS,
        "gridPos": {"h": 8, "w": w, "x": x, "y": y},
        "targets": targets,
        "fieldConfig": {
            "defaults": {
                "unit": unit,
                "min": 0,
                "color": {"mode": "palette-classic"},
                "custom": {
                    "drawStyle": "line",
                    "lineWidth": 2,
                    "fillOpacity": 10 if stack else 0,
                    "showPoints": "never",
                    "spanNulls": True,
                    "stacking": {"mode": "normal" if stack else "none", "group": "A"},
                    "axisSoftMin": 0,
                },
            },
            "overrides": overrides or [],
        },
        "options": {
            "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
            "tooltip": {"mode": "multi", "sort": "desc"},
        },
    }


def fixed_color(series: str, color: str) -> dict:
    return {
        "matcher": {"id": "byName", "options": series},
        "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": color}}],
    }


GREEN, AMBER, RED = "green", "#EAB839", "red"


def q(quantile: float, metric: str, by: str = "") -> str:
    group = f"le{', ' + by if by else ''}"
    return f"histogram_quantile({quantile}, sum by ({group}) (rate({metric}_bucket[$__rate_interval])))"


panels = [
    # ---- Row 1: headline tiles -------------------------------------------
    stat(
        "Queue depth", "sum(llm_queue_depth)", 0,
        thresholds=[{"color": GREEN, "value": None}, {"color": AMBER, "value": 50}, {"color": RED, "value": 200}],
        desc="Jobs waiting for a worker. Rising = workers can't keep up.",
    ),
    stat(
        "Healthy keys", "sum(llm_keys_healthy) / sum(llm_keys_total)", 4, unit="percentunit",
        thresholds=[{"color": RED, "value": None}, {"color": AMBER, "value": 0.34}, {"color": GREEN, "value": 0.67}],
        desc="Share of API keys not cooling down after a 429.",
    ),
    stat(
        "Throughput", "sum(rate(llm_jobs_total[$__rate_interval])) * 60", 8, unit="none", decimals=1,
        desc="Jobs finished per minute.",
    ),
    stat(
        "Success rate",
        'sum(rate(llm_jobs_total{status="succeeded"}[5m])) / sum(rate(llm_jobs_total[5m]))', 12,
        unit="percentunit", decimals=1,
        thresholds=[{"color": RED, "value": None}, {"color": AMBER, "value": 0.95}, {"color": GREEN, "value": 0.99}],
    ),
    stat(
        "Fallback rate",
        '(sum(rate(llm_fallbacks_total[5m])) or vector(0)) / sum(rate(llm_jobs_total{status="succeeded"}[5m]))', 16,
        unit="percentunit", decimals=1,
        thresholds=[{"color": GREEN, "value": None}, {"color": AMBER, "value": 0.05}, {"color": RED, "value": 0.2}],
        desc="Share of answered jobs that needed a fallback model.",
    ),
    stat(
        "Spend, last hour", "sum(increase(llm_cost_usd_total[1h]))", 20, unit="currencyUSD", decimals=2,
        desc="Estimated from token counts and app/pricing.py.",
    ),
    # ---- Row 2: latency ---------------------------------------------------
    ts(
        "Job latency (end to end)",
        [
            target(q(0.50, "llm_job_duration_seconds"), "p50", "A"),
            target(q(0.95, "llm_job_duration_seconds"), "p95", "B"),
            target(q(0.99, "llm_job_duration_seconds"), "p99", "C"),
        ],
        0, 4, unit="s", desc="From POST /generate to final state, including queue wait.",
    ),
    ts(
        "Time to first token",
        [
            target(q(0.50, "llm_time_to_first_token_seconds"), "p50", "A"),
            target(q(0.95, "llm_time_to_first_token_seconds"), "p95", "B"),
        ],
        12, 4, unit="s", desc="What the user feels: how long before text starts appearing.",
    ),
    # ---- Row 3: load --------------------------------------------------------
    ts(
        "Jobs finished per second, by status",
        [target("sum by (status) (rate(llm_jobs_total[$__rate_interval]))", "{{status}}")],
        0, 12, unit="reqps", stack=True,
        overrides=[fixed_color("succeeded", GREEN), fixed_color("failed", RED)],
    ),
    ts(
        "Queue depth",
        [target("sum(llm_queue_depth)", "waiting jobs")],
        12, 12, desc="Compare with throughput: depth rising while throughput is flat means add workers.",
    ),
    # ---- Row 4: key pool & errors ----------------------------------------
    ts(
        "429s per minute, by key",
        [target("sum by (key_id) (rate(llm_rate_limits_total[$__rate_interval])) * 60", "{{key_id}}")],
        0, 20, w=8,
    ),
    ts(
        "Key cooldown remaining",
        [target("max by (key_id) (llm_key_cooldown_seconds)", "{{key_id}}")],
        8, 20, w=8, unit="s",
    ),
    ts(
        "Provider errors per minute, by kind",
        [target("sum by (kind) (rate(llm_provider_errors_total[$__rate_interval])) * 60", "{{kind}}")],
        16, 20, w=8,
    ),
    # ---- Row 5: tokens & cost --------------------------------------------
    ts(
        "Tokens per second",
        [target("sum by (direction) (rate(llm_tokens_total[$__rate_interval]))", "{{direction}}")],
        0, 28,
    ),
    ts(
        "Spend rate, by model",
        [target("sum by (model) (rate(llm_cost_usd_total[$__rate_interval])) * 3600", "{{model}}")],
        12, 28, unit="currencyUSD", desc="Dollars per hour at the current rate.",
    ),
    # ---- Row 6: provider & API -------------------------------------------
    ts(
        "Provider call latency p95, by model",
        [target(q(0.95, 'llm_provider_request_seconds', "model"), "{{model}}")],
        0, 36, unit="s",
    ),
    ts(
        "API requests per second, by route",
        [target("sum by (route) (rate(http_requests_total[$__rate_interval]))", "{{route}}")],
        12, 36, unit="reqps",
    ),
]

dashboard = {
    "uid": "sentinelai",
    "title": "SentinelAI Gateway",
    "tags": ["llm", "celery", "redis"],
    "timezone": "browser",
    "refresh": "5s",
    "time": {"from": "now-15m", "to": "now"},
    "schemaVersion": 39,
    "editable": True,
    "panels": panels,
}

if __name__ == "__main__":
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(dashboard, indent=2) + "\n", encoding="utf-8")
    print(f"wrote {OUT} ({len(panels)} panels)")
