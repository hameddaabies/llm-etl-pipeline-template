"""Tests for the end-to-end orchestrator."""
from __future__ import annotations

import json
import sqlite3

from pipeline import run as run_mod
from pipeline.cost_tracker import BudgetExhausted
from pipeline.models import ProductEnriched, RawProduct


class _FakeTransformer:
    """Enriches every row except the ids listed in ``fail_ids``."""

    def __init__(self, *, fail_ids: set[str], budget_out_at: str | None = None, **_):
        self.fail_ids = fail_ids
        self.budget_out_at = budget_out_at

    def enrich_one(self, raw: RawProduct) -> ProductEnriched:
        if raw.id == self.budget_out_at:
            raise BudgetExhausted("cap reached")
        if raw.id in self.fail_ids:
            raise RuntimeError(f"LLM returned no parsed object for {raw.id}")
        return ProductEnriched(
            id=raw.id, name=raw.name, brand="Acme", category="other", tags=[]
        )


def _patch_pipeline(monkeypatch, tmp_path, transformer, ids=("p1", "p2", "p3")):
    """Point run.main() at an in-memory row source and a throwaway sqlite file."""
    rows = [RawProduct(id=i, name=f"product {i}") for i in ids]
    monkeypatch.setenv("PIPELINE_DB_PATH", str(tmp_path / "out.db"))
    monkeypatch.setattr(run_mod, "extract_from_fixture", lambda _path: iter(rows))
    monkeypatch.setattr(run_mod, "Transformer", lambda **kw: transformer)


def _loaded_ids(tmp_path) -> set[str]:
    with sqlite3.connect(tmp_path / "out.db") as conn:
        return {r[0] for r in conn.execute("SELECT id FROM products")}


def test_bad_row_is_skipped_and_batch_continues(monkeypatch, tmp_path):
    # A row whose enrichment raises must not abort the rows behind it.
    transformer = _FakeTransformer(fail_ids={"p2"})
    _patch_pipeline(monkeypatch, tmp_path, transformer)
    assert run_mod.main() == 0
    assert _loaded_ids(tmp_path) == {"p1", "p3"}


def test_budget_exhausted_still_halts_the_run(monkeypatch, tmp_path):
    # The skip-and-continue path must not swallow BudgetExhausted: a tripped
    # cost cap means stop spending, so p3 is never enriched.
    transformer = _FakeTransformer(fail_ids=set(), budget_out_at="p2")
    _patch_pipeline(monkeypatch, tmp_path, transformer)
    assert run_mod.main() == 0
    assert _loaded_ids(tmp_path) == {"p1"}


def test_jsonl_loader_selected_from_config(monkeypatch, tmp_path):
    # PIPELINE_LOADER=jsonl routes rows to the JSONL file and never creates
    # the sqlite database.
    _patch_pipeline(monkeypatch, tmp_path, _FakeTransformer(fail_ids=set()))
    monkeypatch.setenv("PIPELINE_LOADER", "jsonl")
    monkeypatch.setenv("PIPELINE_JSONL_PATH", str(tmp_path / "out.jsonl"))
    assert run_mod.main() == 0
    lines = (tmp_path / "out.jsonl").read_text(encoding="utf-8").splitlines()
    assert [json.loads(ln)["id"] for ln in lines] == ["p1", "p2", "p3"]
    assert not (tmp_path / "out.db").exists()


def test_parquet_loader_selected_from_config(monkeypatch, tmp_path):
    # PIPELINE_LOADER=parquet writes one Parquet file at PIPELINE_PARQUET_PATH
    # and never creates the sqlite database.
    import pyarrow.parquet as pq

    _patch_pipeline(monkeypatch, tmp_path, _FakeTransformer(fail_ids=set()))
    monkeypatch.setenv("PIPELINE_LOADER", "parquet")
    monkeypatch.setenv("PIPELINE_PARQUET_PATH", str(tmp_path / "out.parquet"))
    assert run_mod.main() == 0
    table = pq.read_table(tmp_path / "out.parquet")
    assert table.column("id").to_pylist() == ["p1", "p2", "p3"]
    assert not (tmp_path / "out.db").exists()


def test_unpriced_model_refuses_to_start(monkeypatch, tmp_path):
    # An unpriced model is billed at $0, which would disable the budget cap.
    # main() must exit non-zero before building the client or loading a row.
    def _no_transformer(**_):
        raise AssertionError("Transformer must not be built for an unpriced model")

    _patch_pipeline(monkeypatch, tmp_path, _FakeTransformer(fail_ids=set()))
    monkeypatch.setattr(run_mod, "Transformer", _no_transformer)
    monkeypatch.setenv("OPENAI_MODEL", "some-unlisted-model")
    assert run_mod.main() == 2
    assert not (tmp_path / "out.db").exists()
