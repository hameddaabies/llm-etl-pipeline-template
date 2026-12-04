"""Budget gate — halts the pipeline before it drains your API credits.

Usage:
    tracker = CostTracker(max_usd=1.00)
    tracker.record(input_tokens=500, output_tokens=120, model="gpt-4o-mini")
    # raises BudgetExhausted if running total >= max_usd

Prices below are a starting point — check OpenAI's pricing page for current
numbers and update PRICE_PER_1M_TOKENS as needed.
"""

from __future__ import annotations

from dataclasses import dataclass, field


class BudgetExhausted(RuntimeError):
    """Raised when cumulative spend reaches the configured cap."""


# USD per 1M tokens. Approximate — update to match your account pricing.
PRICE_PER_1M_TOKENS: dict[str, tuple[float, float]] = {
    # model: (input, output)
    # OpenAI — standard-tier list prices, checked against
    # developers.openai.com/api/docs/pricing on 2026-11-16. Models whose rate
    # depends on context length (gpt-5.4 / gpt-5.5) are left out: a single
    # (input, output) pair would under-price long-context calls.
    "gpt-4o-mini": (0.15, 0.60),
    "gpt-4o": (2.50, 10.00),
    "gpt-4.1-mini": (0.40, 1.60),
    "gpt-4.1": (2.00, 8.00),
    "gpt-5-nano": (0.05, 0.40),
    "gpt-5-mini": (0.25, 2.00),
    "gpt-5": (1.25, 10.00),
    # Anthropic
    "claude-3-5-haiku": (0.80, 4.00),
    "claude-3-5-sonnet": (3.00, 15.00),
    "claude-3-opus": (15.00, 75.00),
    # Google
    "gemini-1.5-flash": (0.075, 0.30),
    "gemini-1.5-pro": (1.25, 5.00),
}


@dataclass
class CostTracker:
    max_usd: float
    spent_usd: float = 0.0
    calls: int = 0
    _per_model_tokens: dict[str, tuple[int, int]] = field(default_factory=dict)
    _custom_prices: dict[str, tuple[float, float]] = field(default_factory=dict)

    def register_model_price(
        self, model: str, *, input_usd_per_1m: float, output_usd_per_1m: float
    ) -> None:
        """Register pricing for a model not in the built-in table.

        Useful for fine-tuned deployments, private endpoints, or models that
        shipped after this template was last updated. Per-instance: does not
        mutate the module-level ``PRICE_PER_1M_TOKENS``. Takes precedence over
        the built-in table when both define the same model.
        """
        self._custom_prices[model] = (input_usd_per_1m, output_usd_per_1m)

    @staticmethod
    def _check_tokens(input_tokens: int, output_tokens: int) -> None:
        """Reject negative token counts before they touch the running total.

        A budget gate must never let a malformed usage payload *subtract* from
        cumulative spend — negative counts would inflate ``remaining_usd`` and
        silently defeat the cap. Zero is allowed (e.g. a cached or empty
        response).
        """
        if input_tokens < 0 or output_tokens < 0:
            raise ValueError(
                "token counts must be non-negative, got "
                f"input_tokens={input_tokens}, output_tokens={output_tokens}"
            )

    def _price_for(self, model: str) -> tuple[float, float]:
        """Resolve (input, output) USD-per-1M pricing for a model.

        Registered custom prices win over the built-in table; unknown models
        resolve to ``(0.0, 0.0)``.
        """
        return self._custom_prices.get(
            model, PRICE_PER_1M_TOKENS.get(model, (0.0, 0.0))
        )

    def is_priced(self, model: str) -> bool:
        """Whether ``model`` has a built-in or registered price.

        Unpriced models are billed at $0, so spend never reaches ``max_usd``
        and the budget cap is silently disabled. Callers should check this
        before a run and refuse to start (or register a price) when it is
        ``False``.
        """
        return model in self._custom_prices or model in PRICE_PER_1M_TOKENS

    @property
    def remaining_usd(self) -> float:
        """USD budget left before the cap, clamped at zero once exhausted."""
        return max(0.0, self.max_usd - self.spent_usd)

    def estimate(self, *, input_tokens: int, output_tokens: int, model: str) -> float:
        """Project a call's USD cost without recording it.

        Lets callers pre-flight an expensive request against the remaining
        budget before spending — e.g. ``if tracker.estimate(...) >
        tracker.remaining_usd: skip``. Pricing resolves identically to
        :meth:`record`. Raises ``ValueError`` on negative token counts.
        """
        self._check_tokens(input_tokens, output_tokens)
        in_price, out_price = self._price_for(model)
        return (input_tokens * in_price + output_tokens * out_price) / 1_000_000

    def record(self, *, input_tokens: int, output_tokens: int, model: str) -> float:
        """Add a call's cost to the running total. Returns the USD delta.

        Raises ``ValueError`` on negative token counts.
        """
        self._check_tokens(input_tokens, output_tokens)
        in_price, out_price = self._price_for(model)
        delta = (input_tokens * in_price + output_tokens * out_price) / 1_000_000
        self.spent_usd += delta
        self.calls += 1
        prev_in, prev_out = self._per_model_tokens.get(model, (0, 0))
        self._per_model_tokens[model] = (prev_in + input_tokens, prev_out + output_tokens)
        if self.spent_usd >= self.max_usd:
            raise BudgetExhausted(
                f"Spent ${self.spent_usd:.4f} / cap ${self.max_usd:.2f} "
                f"after {self.calls} calls"
            )
        return delta

    def summary(self) -> str:
        lines = [
            f"calls={self.calls}  spent=${self.spent_usd:.4f}/{self.max_usd:.2f}",
        ]
        for m, (i, o) in self._per_model_tokens.items():
            lines.append(f"  {m}: in={i} out={o}")
        return "\n".join(lines)

    def breakdown(self) -> dict[str, dict[str, float | int]]:
        """Per-model token + USD spend, structured for dashboards or JSON dumps.

        Returns a dict keyed by model name with ``input_tokens``, ``output_tokens``,
        and ``spent_usd`` for each. Unlike :meth:`summary` this is machine-readable
        and safe to serialize. Models priced at zero (unknown + no registered
        override) still appear with ``spent_usd == 0.0`` so callers can detect
        them.
        """
        out: dict[str, dict[str, float | int]] = {}
        for model, (in_tok, out_tok) in self._per_model_tokens.items():
            in_price, out_price = self._price_for(model)
            spent = (in_tok * in_price + out_tok * out_price) / 1_000_000
            out[model] = {
                "input_tokens": in_tok,
                "output_tokens": out_tok,
                "spent_usd": spent,
            }
        return out
