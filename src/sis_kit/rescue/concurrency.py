"""Optimistic concurrency contention tester with bounded retry on Iceberg v2."""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal

import pyarrow as pa
from pyiceberg.exceptions import CommitFailedException
from sqlalchemy.exc import SQLAlchemyError

from sis_kit.cdc.ingestor import ACTIVE_ARROW_SCHEMA
from sis_kit.rescue.models import OptimisticConflictResult
from sis_kit.shield.decimal_guard import parse_decimal_18_4
from sis_kit.warehouse import LEDGER_EVENTS_TABLE, LocalIcebergWarehouse

BASE_TS_MS = 1_735_000_000_000


class OptimisticConflictTester:
    """Exercises concurrent Iceberg v2 commits and verifies clean bounded-retry convergence."""

    @staticmethod
    def run_concurrent_appends(
        warehouse: LocalIcebergWarehouse,
        *,
        workers: int = 4,
        rows_per_worker: int = 5,
        max_retries: int = 5,
        backoff_base_ms: int = 25,
        table_id: str = LEDGER_EVENTS_TABLE,
    ) -> OptimisticConflictResult:
        """Launch synchronized concurrent writers against the same Iceberg v2 table."""
        if workers <= 0 or rows_per_worker <= 0 or max_retries < 0:
            raise ValueError("workers and rows_per_worker must be > 0; max_retries >= 0.")

        barrier = threading.Barrier(workers)
        lock = threading.Lock()
        retries_count = 0
        succeeded_count = 0

        def _worker(worker_id: int) -> None:
            nonlocal retries_count, succeeded_count
            rows: list[dict[str, object]] = [
                {
                    "entity_pk": f"CONC-W{worker_id:02d}-{i:03d}",
                    "event_id": f"evt-conc-{worker_id}-{i}",
                    "op": "c",
                    "source_ts_ms": BASE_TS_MS + worker_id * 100 + i,
                    "lsn": worker_id * 100 + i,
                    "amount_decimal": Decimal("25.0000"),
                    "partition_key": "2026-12-13",
                }
                for i in range(1, rows_per_worker + 1)
            ]
            arrow_df = pa.Table.from_pylist(rows, schema=ACTIVE_ARROW_SCHEMA)
            barrier.wait(timeout=10.0)

            for attempt in range(max_retries + 1):
                try:
                    cat = warehouse.get_catalog()
                    tbl = cat.load_table(table_id)
                    tbl.append(arrow_df)
                    with lock:
                        succeeded_count += 1
                    return
                except (CommitFailedException, SQLAlchemyError, OSError):
                    if attempt >= max_retries:
                        return
                    with lock:
                        retries_count += 1
                    time.sleep((backoff_base_ms * (attempt + 1)) / 1000.0)

        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [pool.submit(_worker, wid) for wid in range(workers)]
            for fut in futures:
                fut.result()

        final_tbl = warehouse.get_catalog().load_table(table_id)
        final_rows = final_tbl.scan().to_arrow().to_pylist()
        final_total = sum(
            (parse_decimal_18_4(r["amount_decimal"]) for r in final_rows),
            Decimal("0.0000"),
        )
        expected_rows = workers * rows_per_worker
        metadata_intact = (
            succeeded_count == workers
            and len(final_rows) == expected_rows
            and final_total == Decimal("25.0000") * expected_rows
        )
        return OptimisticConflictResult(
            workers=workers,
            max_retries=max_retries,
            total_commits_succeeded=succeeded_count,
            conflict_retries=retries_count,
            final_row_count=len(final_rows),
            final_total_decimal=final_total,
            metadata_intact=metadata_intact,
        )
