"""Gauges that only the API process exports.

Kept out of app/metrics.py on purpose: in multiprocess mode, every worker
process that imported an unlabeled Gauge would export its own zero copy.
"""

from prometheus_client import Gauge

ACTIVE_STREAMS = Gauge("llm_active_streams", "Open SSE connections.")

# Refreshed from Redis on every scrape of /metrics.
QUEUE_DEPTH = Gauge("llm_queue_depth", "Jobs waiting in the broker queue.")
KEYS_TOTAL = Gauge("llm_keys_total", "API keys in the pool.")
KEYS_HEALTHY = Gauge("llm_keys_healthy", "API keys not cooling down.")
KEY_COOLDOWN = Gauge("llm_key_cooldown_seconds", "Cooldown left per key (0 = healthy).", ["key_id"])
