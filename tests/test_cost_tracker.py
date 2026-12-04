import pytest

from pipeline.cost_tracker import BudgetExhausted, CostTracker


def test_single_call_within_budget():
    t = CostTracker(max_usd=1.00)
    t.record(input_tokens=1000, output_tokens=500, model="gpt-4o-mini")
    assert t.calls == 1
    assert t.spent_usd > 0


def test_exhaust_raises():
    t = CostTracker(max_usd=0.0001)
    with pytest.raises(BudgetExhausted):
        t.record(input_tokens=10_000, output_tokens=5_000, model="gpt-4o-mini")


def test_unknown_model_costs_zero():
    t = CostTracker(max_usd=1.00)
    delta = t.record(input_tokens=1_000_000, output_tokens=0, model="some-new-model")
    assert delta == 0.0


@pytest.mark.parametrize(
    ("model", "expected_usd"),
    [
        # 1M input + 1M output tokens == input rate + output rate.
        ("gpt-4.1", 10.00),
        ("gpt-5", 11.25),
        ("gpt-5-mini", 2.25),
        ("gpt-5-nano", 0.45),
    ],
)
def test_gpt5_and_gpt41_rows_are_priced(model, expected_usd):
    # Without a row these resolve to $0 and silently bypass the budget cap.
    t = CostTracker(max_usd=100.0)
    cost = t.estimate(input_tokens=1_000_000, output_tokens=1_000_000, model=model)
    assert cost == pytest.approx(expected_usd)


def test_zero_budget_raises_on_any_priced_call():
    t = CostTracker(max_usd=0.0)
    with pytest.raises(BudgetExhausted):
        t.record(input_tokens=1, output_tokens=1, model="gpt-4o-mini")


def test_breaching_call_is_still_recorded():
    # The call that pushes spend over the cap is counted before BudgetExhausted
    # is raised — callers can read final totals off the tracker after a halt.
    t = CostTracker(max_usd=0.0001)
    with pytest.raises(BudgetExhausted):
        t.record(input_tokens=10_000, output_tokens=5_000, model="gpt-4o-mini")
    assert t.calls == 1
    assert t.spent_usd > t.max_usd
    assert "gpt-4o-mini" in t.summary()


def test_record_rejects_negative_tokens():
    # A negative usage payload must not be allowed to subtract from spend.
    t = CostTracker(max_usd=1.00)
    t.record(input_tokens=1_000_000, output_tokens=0, model="gpt-4o-mini")
    with pytest.raises(ValueError):
        t.record(input_tokens=-1_000_000, output_tokens=0, model="gpt-4o-mini")
    # The rejected call left the running total untouched.
    assert t.calls == 1
    assert t.spent_usd == pytest.approx(0.15)


def test_estimate_rejects_negative_tokens():
    t = CostTracker(max_usd=1.00)
    with pytest.raises(ValueError):
        t.estimate(input_tokens=0, output_tokens=-5, model="gpt-4o-mini")


def test_zero_tokens_are_allowed():
    # Zero is a legitimate count (cached / empty response), not an error.
    t = CostTracker(max_usd=1.00)
    delta = t.record(input_tokens=0, output_tokens=0, model="gpt-4o-mini")
    assert delta == 0.0
    assert t.calls == 1


def test_register_model_price_for_unknown_model():
    t = CostTracker(max_usd=1.00)
    t.register_model_price(
        "ft:gpt-4o-mini:acme:custom",
        input_usd_per_1m=0.30,
        output_usd_per_1m=1.20,
    )
    delta = t.record(
        input_tokens=1_000_000,
        output_tokens=0,
        model="ft:gpt-4o-mini:acme:custom",
    )
    assert delta == pytest.approx(0.30)


def test_is_priced_covers_builtin_and_registered_models():
    t = CostTracker(max_usd=1.00)
    assert t.is_priced("gpt-4o-mini")
    assert not t.is_priced("some-new-model")
    t.register_model_price("some-new-model", input_usd_per_1m=1.0, output_usd_per_1m=2.0)
    assert t.is_priced("some-new-model")

def test_register_model_price_overrides_builtin():
    t = CostTracker(max_usd=10.00)
    t.register_model_price("gpt-4o-mini", input_usd_per_1m=1.00, output_usd_per_1m=2.00)
    delta = t.record(input_tokens=1_000_000, output_tokens=0, model="gpt-4o-mini")
    # Built-in gpt-4o-mini input price is 0.15 / 1M; override is 1.00 / 1M.
    assert delta == pytest.approx(1.00)


def test_remaining_usd_tracks_spend():
    t = CostTracker(max_usd=1.00)
    assert t.remaining_usd == pytest.approx(1.00)
    t.record(input_tokens=1_000_000, output_tokens=0, model="gpt-4o-mini")
    # 1M input tokens at 0.15/1M = $0.15 spent.
    assert t.remaining_usd == pytest.approx(0.85)


def test_remaining_usd_clamps_at_zero_after_exhaustion():
    t = CostTracker(max_usd=0.0001)
    with pytest.raises(BudgetExhausted):
        t.record(input_tokens=10_000, output_tokens=5_000, model="gpt-4o-mini")
    # Overspent past the cap, but the budget left never goes negative.
    assert t.remaining_usd == 0.0


def test_estimate_does_not_record():
    t = CostTracker(max_usd=1.00)
    projected = t.estimate(input_tokens=1_000_000, output_tokens=0, model="gpt-4o-mini")
    assert projected == pytest.approx(0.15)
    # estimate() is read-only: no spend, no call count, no per-model tally.
    assert t.spent_usd == 0.0
    assert t.calls == 0
    assert t.breakdown() == {}


def test_estimate_uses_registered_custom_price():
    t = CostTracker(max_usd=1.00)
    t.register_model_price("ft:custom", input_usd_per_1m=2.00, output_usd_per_1m=8.00)
    projected = t.estimate(input_tokens=1_000_000, output_tokens=500_000, model="ft:custom")
    assert projected == pytest.approx(2.00 + 4.00)


def test_estimate_matches_record_delta():
    # Pre-flight estimate must equal what record() actually charges.
    t = CostTracker(max_usd=10.00)
    projected = t.estimate(input_tokens=1234, output_tokens=567, model="claude-3-5-haiku")
    delta = t.record(input_tokens=1234, output_tokens=567, model="claude-3-5-haiku")
    assert projected == pytest.approx(delta)


def test_breakdown_returns_per_model_spend():
    t = CostTracker(max_usd=10.00)
    t.record(input_tokens=1000, output_tokens=200, model="gpt-4o-mini")
    t.record(input_tokens=500, output_tokens=100, model="gpt-4o-mini")
    t.record(input_tokens=2000, output_tokens=400, model="claude-3-5-haiku")
    b = t.breakdown()
    assert set(b) == {"gpt-4o-mini", "claude-3-5-haiku"}
    assert b["gpt-4o-mini"]["input_tokens"] == 1500
    assert b["gpt-4o-mini"]["output_tokens"] == 300
    # 1500 * 0.15/1M + 300 * 0.60/1M = 0.000225 + 0.00018 = 0.000405
    assert b["gpt-4o-mini"]["spent_usd"] == pytest.approx(0.000405)
    assert b["claude-3-5-haiku"]["spent_usd"] == pytest.approx(
        (2000 * 0.80 + 400 * 4.00) / 1_000_000
    )
    # Per-model spend should sum to the tracker's overall total.
    assert sum(row["spent_usd"] for row in b.values()) == pytest.approx(t.spent_usd)


def test_breakdown_uses_registered_custom_price():
    t = CostTracker(max_usd=10.00)
    t.register_model_price(
        "ft:custom", input_usd_per_1m=2.00, output_usd_per_1m=8.00
    )
    t.record(input_tokens=1_000_000, output_tokens=500_000, model="ft:custom")
    b = t.breakdown()
    assert b["ft:custom"]["spent_usd"] == pytest.approx(2.00 + 4.00)


def test_summary_aggregates_multiple_models():
    t = CostTracker(max_usd=10.00)
    t.record(input_tokens=1000, output_tokens=200, model="gpt-4o-mini")
    t.record(input_tokens=500, output_tokens=100, model="gpt-4o-mini")
    t.record(input_tokens=2000, output_tokens=400, model="claude-3-5-haiku")
    summary = t.summary()
    assert "calls=3" in summary
    assert "gpt-4o-mini: in=1500 out=300" in summary
    assert "claude-3-5-haiku: in=2000 out=400" in summary
