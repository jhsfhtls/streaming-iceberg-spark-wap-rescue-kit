"""Unit tests for WapAuditSuite, WapBranchGovernor, snapshot inspection, and rollback."""

from __future__ import annotations

import hashlib
from decimal import Decimal
from pathlib import Path

from sis_kit.shield import ClientPathShield
from sis_kit.wap import SparkWapSqlPlanner, WapAuditSuite, WapBranchGovernor
from sis_kit.warehouse import LEDGER_EVENTS_TABLE, LocalIcebergWarehouse

BASE_TS = 1_735_000_000_000


def _sample_rows(
    count: int, *, base_amount: int = 100, lsn_start: int = 1
) -> list[dict[str, object]]:
    return [
        {
            "entity_pk": f"ENT-{i:04d}",
            "event_id": f"evt-{lsn_start}-{i}",
            "op": "c",
            "source_ts_ms": BASE_TS + i * 100,
            "lsn": lsn_start + i,
            "amount_decimal": f"{base_amount}.0000",
            "partition_key": "2026-12-13",
        }
        for i in range(1, count + 1)
    ]


def test_odcs_yaml_policy_loads_exact_thresholds() -> None:
    suite = WapAuditSuite.from_odcs_yaml(Path("catalog/iceberg_odcs_contracts.yaml"))
    assert suite.policy.decimal_tolerance == Decimal("0.0000")
    assert suite.policy.max_null_primary_keys == 0
    assert suite.policy.max_duplicate_primary_keys == 0
    assert suite.policy.max_volume_drift_ratio == Decimal("0.2500")


def test_wap_promote_inspect_and_subsecond_rollback(tmp_path: Path) -> None:
    shield = ClientPathShield(state_root=tmp_path / "state")
    wh = LocalIcebergWarehouse(tmp_path / "state" / "warehouse", shield=shield)
    wh.bootstrap()
    suite = WapAuditSuite.from_odcs_yaml(Path("catalog/iceberg_odcs_contracts.yaml"))
    gov = WapBranchGovernor(wh, audit_suite=suite)

    r1 = gov.run_wap_batch(
        _sample_rows(4, base_amount=100, lsn_start=10),
        run_id="run001",
        expected_total_decimal=Decimal("400.0000"),
    )
    assert r1.promoted is True
    assert r1.branch_name == "wap_audit_run001"
    assert r1.main_snapshot_id_after == r1.branch_snapshot_id
    manifest_bytes = Path(r1.manifest_path).read_bytes()
    assert hashlib.sha256(manifest_bytes).hexdigest() == r1.manifest_sha256

    r2 = gov.run_wap_batch(
        _sample_rows(5, base_amount=200, lsn_start=20),
        run_id="run002",
        expected_total_decimal=Decimal("1000.0000"),
    )
    assert r2.promoted is True
    assert r2.main_snapshot_id_before == r1.branch_snapshot_id
    assert r2.main_snapshot_id_after == r2.branch_snapshot_id

    snaps = gov.inspect_snapshots()
    assert len(snaps) >= 3
    current_mains = [s for s in snaps if s.is_current_main]
    assert len(current_mains) == 1
    assert current_mains[0].snapshot_id == r2.branch_snapshot_id

    rb = gov.rollback_to_snapshot(r1.branch_snapshot_id)
    assert rb.previous_snapshot_id == r2.branch_snapshot_id
    assert rb.target_snapshot_id == r1.branch_snapshot_id
    assert rb.elapsed_ms < Decimal("1000.0000")
    assert rb.active_row_count == 4
    assert rb.active_total_decimal == Decimal("400.0000")

    current_after = wh.get_catalog().load_table(LEDGER_EVENTS_TABLE).current_snapshot()
    assert current_after is not None
    assert int(current_after.snapshot_id) == r1.branch_snapshot_id


def test_spark_wap_sql_planner_generates_valid_ddls() -> None:
    assert (
        SparkWapSqlPlanner.build_create_branch_sql("sis_silver.ledger_events_silver", "wap_audit_1")
        == "ALTER TABLE sis_silver.ledger_events_silver CREATE BRANCH wap_audit_1"
    )
    assert "system.fast_forward" in SparkWapSqlPlanner.build_fast_forward_sql(
        "sis_silver.ledger_events_silver", "wap_audit_1"
    )
    assert "system.rollback_to_snapshot" in SparkWapSqlPlanner.build_rollback_sql(
        "sis_silver.ledger_events_silver", 123456
    )
