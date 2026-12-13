"""Small-File Syndrome seeder and Iceberg v2 bin-pack compaction + snapshot expiration."""

from __future__ import annotations

import time
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq

from sis_kit.cdc.ingestor import ACTIVE_ARROW_SCHEMA
from sis_kit.rescue.models import SmallFileCompactionResult
from sis_kit.shield.decimal_guard import parse_decimal_18_4
from sis_kit.warehouse import LEDGER_EVENTS_TABLE, LocalIcebergWarehouse

BASE_TS_MS = 1_735_000_000_000


class SmallFileCompactor:
    """Reproduces small-file explosion (>= 500 files) and measures >= 10x compaction rescue."""

    @staticmethod
    def seed_small_files(
        warehouse: LocalIcebergWarehouse,
        *,
        file_count: int = 500,
        rows_per_file: int = 2,
        batch_commits: int = 5,
        table_id: str = LEDGER_EVENTS_TABLE,
    ) -> int:
        """Write micro-Parquet files and register them across multiple Iceberg commits."""
        if file_count <= 0 or rows_per_file <= 0 or batch_commits <= 0:
            raise ValueError("file_count, rows_per_file, and batch_commits must be positive.")

        seed_dir = warehouse.shield.validate_output_path(
            warehouse.data_dir / "seeded_small_files",
            allow_operations_client=False,
        )
        seed_dir.mkdir(parents=True, exist_ok=True)

        file_paths: list[str] = []
        row_seq = 0
        for file_idx in range(file_count):
            rows: list[dict[str, object]] = []
            for _ in range(rows_per_file):
                row_seq += 1
                cents = 1000 + (row_seq % 900)
                rows.append(
                    {
                        "entity_pk": f"SF-{row_seq:06d}",
                        "event_id": f"evt-sf-{row_seq:06d}",
                        "op": "c",
                        "source_ts_ms": BASE_TS_MS + row_seq,
                        "lsn": row_seq,
                        "amount_decimal": parse_decimal_18_4(f"{cents // 100}.{cents % 100:02d}00"),
                        "partition_key": "2026-12-13",
                    }
                )
            out_file = seed_dir / f"micro_{file_idx:05d}.parquet"
            pq.write_table(pa.Table.from_pylist(rows, schema=ACTIVE_ARROW_SCHEMA), out_file)
            file_paths.append(out_file.as_posix())

        catalog = warehouse.get_catalog()
        chunk_size = max(1, (file_count + batch_commits - 1) // batch_commits)
        for start in range(0, len(file_paths), chunk_size):
            tbl = catalog.load_table(table_id)
            tbl.add_files(file_paths[start : start + chunk_size])

        return file_count

    @staticmethod
    def compact_and_expire(
        warehouse: LocalIcebergWarehouse,
        *,
        retain_last_snapshots: int = 2,
        min_reduction_ratio: Decimal = Decimal("10.0000"),
        table_id: str = LEDGER_EVENTS_TABLE,
    ) -> SmallFileCompactionResult:
        """Compact active Parquet files via bin-pack overwrite and expire old snapshots."""
        catalog = warehouse.get_catalog()
        tbl_before = catalog.load_table(table_id)
        files_before = int(tbl_before.inspect.files().num_rows)
        snapshots_before = len(tbl_before.snapshots())

        t0 = time.perf_counter_ns()
        arrow_before = tbl_before.scan().to_arrow()
        scan_ms_before = parse_decimal_18_4(
            Decimal(time.perf_counter_ns() - t0) / Decimal("1000000")
        )
        rows_before_list = arrow_before.to_pylist()
        rows_before = len(rows_before_list)
        sum_before = sum(
            (parse_decimal_18_4(r["amount_decimal"]) for r in rows_before_list),
            Decimal("0.0000"),
        )

        # Bin-pack rewrite into a single compacted Parquet data file.
        tbl_before.overwrite(arrow_before)

        tbl_mid = catalog.load_table(table_id)
        snaps_sorted = sorted(tbl_mid.snapshots(), key=lambda s: int(s.timestamp_ms))
        cur_snap = tbl_mid.current_snapshot()
        cur_id = int(cur_snap.snapshot_id) if cur_snap is not None else None
        keep_count = max(1, retain_last_snapshots)
        candidates = snaps_sorted[:-keep_count] if len(snaps_sorted) > keep_count else []
        to_expire = [int(s.snapshot_id) for s in candidates if int(s.snapshot_id) != cur_id]

        snapshots_expired = 0
        if to_expire:
            tbl_mid.maintenance.expire_snapshots().by_ids(to_expire).commit()
            snapshots_expired = len(to_expire)

        tbl_after = catalog.load_table(table_id)
        files_after = int(tbl_after.inspect.files().num_rows)
        snapshots_after = len(tbl_after.snapshots())

        t1 = time.perf_counter_ns()
        arrow_after = tbl_after.scan().to_arrow()
        scan_ms_after = parse_decimal_18_4(
            Decimal(time.perf_counter_ns() - t1) / Decimal("1000000")
        )
        rows_after_list = arrow_after.to_pylist()
        rows_after = len(rows_after_list)
        sum_after = sum(
            (parse_decimal_18_4(r["amount_decimal"]) for r in rows_after_list),
            Decimal("0.0000"),
        )

        reduction_ratio = parse_decimal_18_4(Decimal(files_before) / Decimal(max(1, files_after)))
        parity_ok = (
            rows_before == rows_after
            and sum_before == sum_after
            and reduction_ratio >= parse_decimal_18_4(min_reduction_ratio)
        )
        return SmallFileCompactionResult(
            files_before=files_before,
            files_after=files_after,
            reduction_ratio=reduction_ratio,
            snapshots_before=snapshots_before,
            snapshots_after=snapshots_after,
            snapshots_expired=snapshots_expired,
            scan_ms_before=scan_ms_before,
            scan_ms_after=scan_ms_after,
            rows_before=rows_before,
            rows_after=rows_after,
            sum_decimal_before=sum_before,
            sum_decimal_after=sum_after,
            parity_ok=parity_ok,
        )
