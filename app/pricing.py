"""Token prices used for the cost metric (USD per million tokens).

Check these against https://platform.claude.com/docs/en/about-claude/pricing
when you change models; prices change. Costs here ignore prompt-caching
discounts and Haiku 5.5's higher rate for prompts over 100K tokens, so treat
the dashboard number as an estimate, not an invoice.
"""

from __future__ import annotations

# model -> (input $/MTok, output $/MTok)
PRICES_PER_MTOK: dict[str, tuple[float, float]] = {
    "claude-fable-5-2": (8.00, 40.00),
    "claude-opus-5-5": (4.00, 20.00),
    "claude-sonnet-5-5": (2.00, 10.00),
    "claude-haiku-5-5": (0.10, 0.50),
}


def cost_usd(model: str, input_tokens: int, output_tokens: int) -> float | None:
    """Estimated cost, or None for a model with no known price."""
    price = PRICES_PER_MTOK.get(model)
    if price is None:
        return None
    return (input_tokens * price[0] + output_tokens * price[1]) / 1_000_000
