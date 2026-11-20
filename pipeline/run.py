"""End-to-end orchestrator.

Run with:  python -m pipeline.run
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path

from dotenv import load_dotenv

from .config import PipelineConfig
from .cost_tracker import BudgetExhausted, CostTracker
from .extract import extract_from_fixture
from .load import JsonlLoader, SqliteLoader
from .transform import Transformer

LOG = logging.getLogger("pipeline")


def make_loader(cfg: PipelineConfig) -> SqliteLoader | JsonlLoader:
    """Build the loader selected by ``PIPELINE_LOADER`` (``sqlite`` or ``jsonl``)."""
    if cfg.loader == "jsonl":
        return JsonlLoader(cfg.jsonl_path)
    return SqliteLoader(cfg.db_path)


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s | %(message)s",
    )
    load_dotenv()
    cfg = PipelineConfig()

    fixture = Path(__file__).resolve().parent.parent / "fixtures" / "products.json"

    tracker = CostTracker(max_usd=cfg.max_usd)
    transformer = Transformer(model=cfg.openai_model, cost_tracker=tracker)
    processed = 0
    failed = 0
    with make_loader(cfg) as loader:
        for raw in extract_from_fixture(fixture):
            try:
                enriched = transformer.enrich_one(raw)
            except BudgetExhausted as e:
                LOG.warning("budget exhausted: %s — stopping early", e)
                break
            except Exception:
                # One malformed row must not abort the batch. Transient errors
                # were already retried inside enrich_one, so reaching here means
                # this row is genuinely bad — record it and move on. Only
                # BudgetExhausted (handled above) halts the run.
                LOG.exception("enrichment failed for id=%s — skipping row", raw.id)
                failed += 1
                continue
            loader.upsert(enriched)
            processed += 1
            LOG.info(
                "loaded id=%s brand=%s category=%s",
                enriched.id, enriched.brand, enriched.category,
            )

    LOG.info("done. processed=%d failed=%d\n%s", processed, failed, tracker.summary())
    return 0


if __name__ == "__main__":
    sys.exit(main())
