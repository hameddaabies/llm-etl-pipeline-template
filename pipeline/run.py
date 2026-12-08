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
from .load import JsonlLoader, ParquetLoader, SqliteLoader
from .transform import Transformer

LOG = logging.getLogger("pipeline")


def make_loader(cfg: PipelineConfig) -> SqliteLoader | JsonlLoader | ParquetLoader:
    """Build the loader selected by ``PIPELINE_LOADER``.

    ``sqlite`` (default), ``jsonl`` or ``parquet``; each writes to the path in
    its own ``PIPELINE_*_PATH`` setting.
    """
    if cfg.loader == "jsonl":
        return JsonlLoader(cfg.jsonl_path)
    if cfg.loader == "parquet":
        return ParquetLoader(cfg.parquet_path)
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
    if not tracker.is_priced(cfg.openai_model):
        # An unpriced model books every call at $0, so the cap would never
        # trip and the run would spend without limit. Refuse before any call.
        LOG.error(
            "no price for OPENAI_MODEL=%s — add it to PRICE_PER_1M_TOKENS so "
            "the PIPELINE_MAX_USD budget cap can be enforced",
            cfg.openai_model,
        )
        return 2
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
