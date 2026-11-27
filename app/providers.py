"""LLM providers behind one interface, so the worker doesn't care who it calls.

Every provider maps its own errors onto three classes, because the worker
reacts differently to each:
- RateLimited     -> put THIS key on cooldown, immediately try the next key
- TransientError  -> back off and retry (5xx, overloaded, timeouts, network)
- PermanentError  -> fail the job now; retrying won't help (bad request, auth)
"""

from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass
from typing import Awaitable, Callable, Protocol

OnText = Callable[[str], Awaitable[None]]


@dataclass(frozen=True)
class Completion:
    text: str
    model: str  # the model that actually served the request
    input_tokens: int
    output_tokens: int
    stop_reason: str | None


class ProviderError(Exception):
    pass


class RateLimited(ProviderError):
    def __init__(self, msg: str = "rate limited", retry_after: float | None = None):
        super().__init__(msg)
        self.retry_after = retry_after


class TransientError(ProviderError):
    pass


class PermanentError(ProviderError):
    pass


class Provider(Protocol):
    async def complete(
        self,
        *,
        api_key: str,
        model: str,
        prompt: str,
        max_tokens: int,
        on_text: OnText | None = None,
    ) -> Completion: ...


# --------------------------------------------------------------------------- #
# Anthropic (official SDK)
# --------------------------------------------------------------------------- #


def _retry_after(exc) -> float | None:
    try:
        return float(exc.response.headers.get("retry-after"))
    except (AttributeError, TypeError, ValueError):
        return None


class AnthropicProvider:
    """Calls Claude through the official `anthropic` SDK, streaming the response.

    SDK retries are turned OFF (max_retries=0): on a 429 we want to switch to
    a different key straight away, not have the SDK wait on the same one.
    Server-side refusal fallbacks are on (`fallbacks="default"`).
    """

    def __init__(self, timeout_s: float = 120.0):
        self._timeout = timeout_s
        self._clients: dict[str, object] = {}

    def _client(self, api_key: str):
        import anthropic

        if api_key not in self._clients:
            self._clients[api_key] = anthropic.AsyncAnthropic(
                api_key=api_key, max_retries=0, timeout=self._timeout
            )
        return self._clients[api_key]

    async def complete(self, *, api_key, model, prompt, max_tokens, on_text=None) -> Completion:
        import anthropic

        client = self._client(api_key)
        try:
            async with client.beta.messages.stream(
                model=model,
                max_tokens=max_tokens,
                betas=["server-side-fallback-2026-07-01"],
                fallbacks="default",
                messages=[{"role": "user", "content": prompt}],
            ) as stream:
                async for text in stream.text_stream:
                    if on_text is not None:
                        await on_text(text)
                msg = await stream.get_final_message()
        # Most specific first.
        except anthropic.RateLimitError as e:
            raise RateLimited(str(e), _retry_after(e)) from e
        except (anthropic.APITimeoutError, anthropic.APIConnectionError) as e:
            raise TransientError(str(e)) from e
        except anthropic.APIStatusError as e:
            if e.status_code >= 500 or e.status_code in (408, 409):
                raise TransientError(f"{e.status_code}: {e}") from e
            raise PermanentError(f"{e.status_code}: {e}") from e

        if msg.stop_reason == "refusal":
            raise PermanentError("Model declined the request (refusal).")
        text = "".join(b.text for b in msg.content if b.type == "text")
        return Completion(
            text=text,
            model=msg.model,
            input_tokens=msg.usage.input_tokens,
            output_tokens=msg.usage.output_tokens,
            stop_reason=msg.stop_reason,
        )


# --------------------------------------------------------------------------- #
# Fake provider: free, offline, and able to misbehave on purpose
# --------------------------------------------------------------------------- #


class FakeProvider:
    """Simulates an LLM for tests, demos and load tests without spending money.

    rate_limit_rate / error_rate inject 429s and 5xx-style failures so you can
    watch key rotation, backoff and fallback work. `script` forces an exact
    sequence of outcomes (handy in tests): each item is "ok", "429", "500",
    "400", or "500mid" (streams a few tokens, THEN fails, like a dropped
    connection halfway through a response).
    """

    def __init__(
        self,
        latency_s: float = 0.05,
        rate_limit_rate: float = 0.0,
        error_rate: float = 0.0,
        seed: int | None = None,
        script: list[str] | None = None,
        retry_after_s: float = 30,
    ):
        self.latency_s = latency_s
        self.rate_limit_rate = rate_limit_rate
        self.error_rate = error_rate
        self.retry_after_s = retry_after_s
        self._rng = random.Random(seed)
        self._script = list(script or [])
        self.calls: list[tuple[str, str]] = []  # (api_key, model)

    def _next_outcome(self) -> str:
        if self._script:
            return self._script.pop(0)
        r = self._rng.random()
        if r < self.rate_limit_rate:
            return "429"
        if r < self.rate_limit_rate + self.error_rate:
            # Half fail up front, half drop the connection partway through.
            return "500" if self._rng.random() < 0.5 else "500mid"
        return "ok"

    async def complete(self, *, api_key, model, prompt, max_tokens, on_text=None) -> Completion:
        self.calls.append((api_key, model))
        outcome = self._next_outcome()
        if outcome == "429":
            raise RateLimited("fake 429", retry_after=self.retry_after_s)
        if outcome == "500":
            raise TransientError("fake 500")
        if outcome == "400":
            raise PermanentError("fake 400")

        words = f"[{model}] echo: {prompt}".split()[:max_tokens]
        for i, w in enumerate(words):
            if outcome == "500mid" and i == 2:
                raise TransientError("fake connection drop mid-stream")
            await asyncio.sleep(self.latency_s / max(len(words), 1))
            if on_text is not None:
                await on_text(w + " ")
        return Completion(
            text=" ".join(words),
            model=model,
            input_tokens=len(prompt.split()),
            output_tokens=len(words),
            stop_reason="end_turn",
        )


def build_provider(name: str) -> Provider:
    import os

    if name == "anthropic":
        return AnthropicProvider()
    if name == "fake":
        return FakeProvider(
            latency_s=float(os.getenv("FAKE_LATENCY_S", "0.5")),
            rate_limit_rate=float(os.getenv("FAKE_RATE_LIMIT_RATE", "0.05")),
            error_rate=float(os.getenv("FAKE_ERROR_RATE", "0.02")),
            retry_after_s=float(os.getenv("FAKE_RETRY_AFTER_S", "5")),
        )
    raise ValueError(f"Unknown PROVIDER {name!r} (use 'fake' or 'anthropic')")
