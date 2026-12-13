"""Adversarial tests proving poisoned WAP batches freeze on branch and never touch main."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from sis_kit.shield import ClientPathShield
from sis_kit.wap import WapAuditSuite, WapBranchGovernor
from sis_kit.warehouse import LEDGER_EVENTS_TABLE, LocalIcebergWarehouse

BASE_TS = 1_735_000_000_000


def _healthy_batch() -> list[dict[str, object]]:
    return [
        {
            "entity_pk": f"ENT-{i:04d}",
            "event_id": f"evt-base-{i}",
            "op": "c",
            "source_ts_ms": BASE_TS + i * 100,
            "lsn": i,
            "amount_decimal": "100.0000",
            "partition_key": "2026-12-13",
        }
        for i in range(1, 5)
    ]


def _setup_governor(tmp_path: Path) -> tuple[LocalIcebergWarehouse, WapBranchGovernor, int]:
    shield = ClientPathShield(state_root=tmp_path / "state")
    wh = LocalIcebergWarehouse(tmp_path / "state" / "warehouse", shield=shield)
    wh.bootstrap()
    suite = WapAuditSuite.from_odcs_yaml(Path("catalog/iceberg_odcs_contracts.yaml"))
    gov = WapBranchGovernor(wh, audit_suite=suite)
    baseline = gov.run_wap_batch(
        _healthy_batch(),
        run_id="baseline",
        expected_total_decimal=Decimal("400.0000"),
    )
    assert baseline.promoted is True
    assert baseline.main_snapshot_id_after is not None
    return wh, gov, baseline.main_snapshot_id_after


def _assert_main_intact(wh: LocalIcebergWarehouse, expected_snap_id: int) -> None:
    tbl = wh.get_catalog().load_table(LEDGER_EVENTS_TABLE)
    snap = tbl.current_snapshot()
    assert snap is not None
    assert int(snap.snapshot_id) == expected_snap_id
    rows = tbl.scan().to_arrow().to_pylist()
    assert len(rows) == 4
    assert sum((r["amount_decimal"] for r in rows), Decimal("0.0000")) == Decimal("400.0000")


def test_poisoned_duplicate_pk_freezes_branch_and_protects_main(tmp_path: Path) -> None:
    wh, gov, snap_id = _setup_governor(tmp_path)
    poisoned = _healthy_batch()
    poisoned[1] = {**poisoned[1], "entity_pk": "ENT-0001"}

    res = gov.run_wap_batch(poisoned, run_id="dup_pk")
    assert res.promoted is False
    assert res.main_snapshot_id_after == snap_id
    failed = {c.check_name for c in res.audit.checks if not c.passed}
    assert "duplicate_primary_keys" in failed
    _assert_main_intact(wh, snap_id)

    tbl = wh.get_catalog().load_table(LEDGER_EVENTS_TABLE)
    assert "wap_audit_dup_pk" in tbl.refs()


def test_poisoned_blank_pk_protects_main(tmp_path: Path) -> None:
    wh, gov, snap_id = _setup_governor(tmp_path)
    poisoned = _healthy_batch()
    poisoned[0] = {**poisoned[0], "entity_pk": ""}

    res = gov.run_wap_batch(poisoned, run_id="blank_pk")
    assert res.promoted is False
    failed = {c.check_name for c in res.audit.checks if not c.passed}
    assert "null_primary_keys" in failed
    _assert_main_intact(wh, snap_id)


def test_poisoned_negative_or_reconciliation_mismatch_protects_main(tmp_path: Path) -> None:
    wh, gov, snap_id = _setup_governor(tmp_path)
    poisoned = _healthy_batch()
    poisoned[2] = {**poisoned[2], "amount_decimal": "-50.0000"}

    res = gov.run_wap_batch(
        poisoned,
        run_id="neg_amt",
        expected_total_decimal=Decimal("400.0000"),
    )
    assert res.promoted is False
    failed = {c.check_name for c in res.audit.checks if not c.passed}
    assert "decimal_integrity_and_reconciliation" in failed
    _assert_main_intact(wh, snap_id)


def test_poisoned_volume_drift_protects_main(tmp_path: Path) -> None:
    wh, gov, snap_id = _setup_governor(tmp_path)
    res = gov.run_wap_batch(_healthy_batch()[:1], run_id="vol_drop")
    assert res.promoted is False
    failed = {c.check_name for c in res.audit.checks if not c.passed}
    assert "volume_drift" in failed
    _assert_main_intact(wh, snap_id)


def test_invalid_rollback_target_raises_and_leaves_main_intact(tmp_path: Path) -> None:
    wh, gov, snap_id = _setup_governor(tmp_path)
    with pytest.raises(ValueError, match="does not exist"):
        gov.rollback_to_snapshot(999_999_999_999)
    _assert_main_intact(wh, snap_id)
