"""Unit tests for SmallFileCompactor, SkewedJoinSalter, SparkRescueSqlPlanner, and FinOps."""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

from sis_kit.generators import generate_skew_datasets
from sis_kit.rescue import (
    RescueBenchmarkSuite,
    SkewedJoinSalter,
    SmallFileCompactor,
    SparkRescueSqlPlanner,
)
from sis_kit.shield import ClientPathShield, reject_nested_floats
from sis_kit.warehouse import LocalIcebergWarehouse


def test_small_file_compaction_achieves_10x_reduction_and_parity(tmp_path: Path) -> None:
    shield = ClientPathShield(state_root=tmp_path / "state")
    wh = LocalIcebergWarehouse(tmp_path / "state" / "warehouse", shield=shield)
    wh.bootstrap()

    seeded = SmallFileCompactor.seed_small_files(
        wh, file_count=500, rows_per_file=2, batch_commits=5
    )
    assert seeded == 500

    res = SmallFileCompactor.compact_and_expire(wh, retain_last_snapshots=2)
    assert res.files_before == 500
    assert res.files_after == 1
    assert res.reduction_ratio >= Decimal("10.0000")
    assert res.snapshots_expired >= 1
    assert res.snapshots_after <= 2
    assert res.rows_before == 1000
    assert res.rows_after == 1000
    assert res.sum_decimal_before == res.sum_decimal_after
    assert res.parity_ok is True


def test_skewed_join_salting_balances_90pct_hot_key_with_exact_parity() -> None:
    fact, dim = generate_skew_datasets(seed=42, fact_rows=10_000, dim_rows=200)
    res = SkewedJoinSalter().run_benchmark(fact, dim, salt_buckets=16, num_partitions=16)

    assert res.fact_rows == 10_000
    assert res.joined_rows_before == 10_000
    assert res.joined_rows_after == 10_000
    assert res.skew_ratio_before > Decimal("10.0000")
    assert res.skew_ratio_after <= Decimal("2.5000")
    assert res.baseline_total_decimal == res.salted_total_decimal
    assert res.parity_ok is True


def test_spark_rescue_sql_planner_and_suite_scorecard_export(tmp_path: Path) -> None:
    binpack_sql = SparkRescueSqlPlanner.build_binpack_compaction_sql(
        "sis_silver.ledger_events_silver"
    )
    expire_sql = SparkRescueSqlPlanner.build_expire_snapshots_sql(
        "sis_silver.ledger_events_silver", retain_last=2
    )
    aqe_cfg = SparkRescueSqlPlanner.build_aqe_skew_spark_config()
    assert "rewrite_data_files" in binpack_sql and "binpack" in binpack_sql
    assert "expire_snapshots" in expire_sql
    assert aqe_cfg["spark.sql.adaptive.skewJoin.enabled"] == "true"

    shield = ClientPathShield(state_root=tmp_path / "state")
    wh = LocalIcebergWarehouse(tmp_path / "state" / "warehouse", shield=shield)
    suite = RescueBenchmarkSuite.from_yaml(Path("catalog/rescue_benchmarks.yaml"))
    scorecard = suite.run_all(wh, fact_rows_override=10_000, small_file_count_override=500)

    assert scorecard.all_gates_passed is True
    assert scorecard.estimated_s3_list_get_savings_pct >= Decimal("90.0000")
    assert scorecard.estimated_compute_skew_savings_pct > Decimal("50.0000")

    out_path = suite.export_scorecard(
        scorecard, tmp_path / "state" / "scorecard.json", shield=shield
    )
    parsed = json.loads(out_path.read_text(encoding="utf-8"))
    reject_nested_floats(parsed)
    assert parsed["all_gates_passed"] is True
