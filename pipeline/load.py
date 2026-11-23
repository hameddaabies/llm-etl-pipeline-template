"""Load step — write enriched rows to a target store.

The template ships with three loaders:
- ``SqliteLoader`` — embedded SQL, good for local runs and testing.
- ``JsonlLoader`` — newline-delimited JSON, zero dependencies; useful for
  dry-run inspection, piping to jq, or staging files for BigQuery / S3.
- ``ParquetLoader`` — typed columnar file for DuckDB, pandas or a lakehouse.

Implement the three-method ``Loader`` protocol to add MySQL or Postgres
without touching the orchestrator. All shipped loaders are also
context managers — ``with SqliteLoader(path) as loader: ...`` opens on entry
and closes on exit even if the load body raises.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from types import TracebackType
from typing import IO, Protocol

from .models import ProductEnriched


class Loader(Protocol):
    def open(self) -> None: ...
    def upsert(self, row: ProductEnriched) -> None: ...
    def close(self) -> None: ...


class _ManagedLoader:
    """Mixin giving a loader ``with`` support over its open()/close() pair.

    Entering the block calls ``open()`` and yields the loader; leaving it
    always calls ``close()`` — even if the body raises — so a connection or
    file handle is never leaked on an error mid-load. ``open``/``close`` come
    from the concrete loader subclass.
    """

    def open(self) -> None: ...  # pragma: no cover - provided by subclass
    def close(self) -> None: ...  # pragma: no cover - provided by subclass

    def __enter__(self) -> _ManagedLoader:
        self.open()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()


class SqliteLoader(_ManagedLoader):
    DDL = """
    CREATE TABLE IF NOT EXISTS products (
        id         TEXT PRIMARY KEY,
        name       TEXT NOT NULL,
        brand      TEXT NOT NULL,
        category   TEXT NOT NULL,
        tags       TEXT NOT NULL,
        price_usd  REAL
    )
    """

    UPSERT = """
    INSERT INTO products (id, name, brand, category, tags, price_usd)
    VALUES (:id, :name, :brand, :category, :tags, :price_usd)
    ON CONFLICT(id) DO UPDATE SET
        name       = excluded.name,
        brand      = excluded.brand,
        category   = excluded.category,
        tags       = excluded.tags,
        price_usd  = excluded.price_usd
    """

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = str(db_path)
        self._conn: sqlite3.Connection | None = None

    def open(self) -> None:
        self._conn = sqlite3.connect(self.db_path)
        self._conn.execute(self.DDL)
        self._conn.commit()

    def upsert(self, row: ProductEnriched) -> None:
        assert self._conn is not None, "call open() first"
        self._conn.execute(
            self.UPSERT,
            {
                "id": row.id,
                "name": row.name,
                "brand": row.brand,
                "category": row.category,
                "tags": ",".join(row.tags),
                "price_usd": row.price_usd,
            },
        )
        self._conn.commit()

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None


class JsonlLoader(_ManagedLoader):
    """Write enriched products as newline-delimited JSON (JSONL).

    ``mode="a"`` (default) appends to an existing file so incremental runs
    accumulate rows safely.  Use ``mode="w"`` to truncate on open.
    Each ``upsert`` call flushes immediately, so the file is readable while
    the pipeline is still running.
    """

    def __init__(self, path: str | Path, *, mode: str = "a") -> None:
        self.path = Path(path)
        self._mode = mode
        self._fh: IO[str] | None = None

    def open(self) -> None:
        self._fh = self.path.open(self._mode, encoding="utf-8")

    def upsert(self, row: ProductEnriched) -> None:
        """Append one JSON line; flush so readers see it immediately."""
        assert self._fh is not None, "call open() first"
        self._fh.write(row.model_dump_json() + "\n")
        self._fh.flush()

    def close(self) -> None:
        if self._fh is not None:
            self._fh.close()
            self._fh = None


class ParquetLoader(_ManagedLoader):
    """Write enriched products to a single Parquet file, keyed by ``id``.

    Parquet files cannot be appended in place, so rows are buffered in memory
    and written once on ``close()``. ``open()`` reads any existing file into
    the buffer first, so a re-run upserts by ``id`` (last write wins) exactly
    like ``SqliteLoader`` instead of duplicating rows. The file is written to
    a temporary sibling and renamed over the target, so a crash mid-write
    never leaves a truncated file. ``pyarrow`` is imported lazily so the
    other loaders do not pay for it.
    """

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self._rows: dict[str, dict] | None = None

    def open(self) -> None:
        import pyarrow.parquet as pq

        self._rows = {}
        if self.path.exists():
            for rec in pq.read_table(self.path).to_pylist():
                self._rows[rec["id"]] = rec

    def upsert(self, row: ProductEnriched) -> None:
        """Buffer one row, replacing any earlier row with the same ``id``."""
        assert self._rows is not None, "call open() first"
        self._rows[row.id] = row.model_dump()

    def close(self) -> None:
        if self._rows is None:
            return
        import pyarrow as pa
        import pyarrow.parquet as pq

        schema = pa.schema([
            ("id", pa.string()),
            ("name", pa.string()),
            ("brand", pa.string()),
            ("category", pa.string()),
            ("tags", pa.list_(pa.string())),
            ("price_usd", pa.float64()),
        ])
        table = pa.Table.from_pylist(list(self._rows.values()), schema=schema)
        tmp = self.path.with_name(self.path.name + ".tmp")
        pq.write_table(table, tmp)
        tmp.replace(self.path)
        self._rows = None
