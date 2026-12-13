"""Adversarial tests for optimistic concurrency contention and compaction gate failure."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

from sis_kit.rescue import OptimisticConflictTester, SmallFileCompactor
from sis_kit.shield import ClientPathShield
from sis_kit.warehouse import LocalIcebergWarehouse


def test_optimistic_concurrency_4_workers_converge_without_corruption(tmp_path: Path) -> None:
    shield = ClientPathShield(state_root=tmp_path / "state")
    wh = LocalIcebergWarehouse(tmp_path / "state" / "warehouse", shield=shield)
    wh.bootstrap()

    res = OptimisticConflictTester.run_concurrent_appends(
        wh, workers=4, rows_per_worker=5, max_retries=8, backoff_base_ms=15
    )
    assert res.total_commits_succeeded == 4
    assert res.final_row_count == 20
    assert res.final_total_decimal == Decimal("500.0000")
    assert res.metadata_intact is True


def test_compaction_gate_fails_when_reduction_ratio_below_threshold(tmp_path: Path) -> None:
    shield = ClientPathShield(state_root=tmp_path / "state")
    wh = LocalIcebergWarehouse(tmp_path / "state" / "warehouse", shield=shield)
    wh.bootstrap()

    SmallFileCompactor.seed_small_files(wh, file_count=1, rows_per_file=2, batch_commits=1)
    res = SmallFileCompactor.compact_and_expire(wh, min_reduction_ratio=Decimal("10.0000"))
    assert res.files_before == 1
    assert res.files_after == 1
    assert res.reduction_ratio == Decimal("1.0000")
    assert res.parity_ok is False
