"""Interactive load test with Locust (pip install locust).

    locust -f loadtest/locustfile.py --host http://localhost:8000
    # then open http://localhost:8089, or run headless:
    locust -f loadtest/locustfile.py --host http://localhost:8000 \
           --headless -u 50 -r 10 -t 2m

Each simulated user submits a prompt, then reads the SSE stream to the end,
so Locust's numbers cover the full wait, not just the 202.
"""

import json
import time

from locust import HttpUser, between, events, task


class GatewayUser(HttpUser):
    wait_time = between(0.5, 2)

    @task
    def generate_and_stream(self):
        start = time.perf_counter()
        with self.client.post(
            "/generate", json={"prompt": "explain backpressure briefly", "max_tokens": 64},
            name="POST /generate", catch_response=True,
        ) as r:
            if r.status_code == 503:
                r.success()  # backpressure working as designed, not an error
                events.request.fire(
                    request_type="BACKPRESSURE", name="503 queue full",
                    response_time=r.elapsed.total_seconds() * 1000, response_length=0, exception=None,
                )
                return
            if r.status_code != 202:
                r.failure(f"unexpected {r.status_code}")
                return
            stream_url = r.json()["stream_url"]

        first_token = None
        status = "error"
        with self.client.get(stream_url, stream=True, name="GET /stream/{job_id}", timeout=300) as s:
            event = None
            for raw in s.iter_lines():
                line = raw.decode() if isinstance(raw, bytes) else raw
                if line.startswith("event: "):
                    event = line[7:]
                elif line.startswith("data: ") and event:
                    if event == "token" and first_token is None:
                        first_token = time.perf_counter()
                    if event == "done":
                        status = json.loads(line[6:]).get("status", "error")
                        break

        now = time.perf_counter()
        if first_token is not None:
            events.request.fire(
                request_type="SSE", name="time to first token",
                response_time=(first_token - start) * 1000, response_length=0, exception=None,
            )
        events.request.fire(
            request_type="SSE", name="end to end",
            response_time=(now - start) * 1000, response_length=0,
            exception=None if status == "succeeded" else Exception(f"job {status}"),
        )
