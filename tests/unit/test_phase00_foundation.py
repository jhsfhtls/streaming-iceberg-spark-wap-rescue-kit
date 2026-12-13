"""Unit tests for Phase 00 Foundation (Shield, Decimal Guard, Iceberg v2 Warehouse, Generators)."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pytest

from sis_kit.generators import generate_cdc_events, generate_skew_datasets
from sis_kit.shield import (
    ClientPathShield,
    ClientPathShieldError,
    DecimalPrecisionError,
    FloatForbiddenError,
    parse_decimal_18_4,
    reject_nested_floats,
)
from sis_kit.warehouse import LEDGER_EVENTS_TABLE, TOMBSTONES_TABLE, LocalIcebergWarehouse


def test_client_path_shield_allows_state_root_and_operations(tmp_path: Path) -> None:
    state_root = tmp_path / "sis-state"
    ops_root = tmp_path / "operations"
    repo_root = tmp_path / "streaming-iceberg-spark-wap-rescue-kit"
    shield = ClientPathShield(state_root=state_root, operations_root=ops_root, repo_root=repo_root)

    ok_state = shield.validate_output_path(state_root / "warehouse")
    ok_client = shield.validate_output_path(ops_root / "Clientes" / "Acme" / "report.md")
    assert ok_state == (state_root / "warehouse").resolve()
    assert ok_client == (ops_root / "Clientes" / "Acme" / "report.md").resolve()


def test_client_path_shield_blocks_public_repo_core_and_traversal(tmp_path: Path) -> None:
    state_root = tmp_path / "sis-state"
    ops_root = tmp_path / "operations"
    repo_root = tmp_path / "streaming-iceberg-spark-wap-rescue-kit"
    shield = ClientPathShield(state_root=state_root, operations_root=ops_root, repo_root=repo_root)

    with pytest.raises(ClientPathShieldError):
        shield.validate_output_path(repo_root / "data" / "leak.parquet")
    with pytest.raises(ClientPathShieldError):
        shield.validate_output_path(tmp_path / "core" / "secret.json")
    with pytest.raises(ClientPathShieldError):
        shield.validate_output_path(state_root / ".." / "escape")
    with pytest.raises(ClientPathShieldError):
        shield.validate_output_path(ops_root / "Clientes")


def test_decimal_guard_enforces_zero_float_and_round_half_even() -> None:
    assert parse_decimal_18_4("12.34565") == Decimal("12.3456")
    assert parse_decimal_18_4("12.34575") == Decimal("12.3458")
    assert parse_decimal_18_4(100) == Decimal("100.0000")

    with pytest.raises(FloatForbiddenError):
        parse_decimal_18_4(10.5)
    with pytest.raises(FloatForbiddenError):
        parse_decimal_18_4(True)
    with pytest.raises(DecimalPrecisionError):
        parse_decimal_18_4("999999999999999.0000")
    with pytest.raises(FloatForbiddenError):
        reject_nested_floats({"rows": [{"amount": 1.25}]})


def test_local_iceberg_warehouse_bootstraps_v2_offline(tmp_path: Path) -> None:
    shield = ClientPathShield(state_root=tmp_path / "state")
    wh = LocalIcebergWarehouse(tmp_path / "state" / "warehouse", shield=shield)

    res1 = wh.bootstrap()
    res2 = wh.bootstrap()
    assert res1.tables == (LEDGER_EVENTS_TABLE, TOMBSTONES_TABLE)
    assert res1.format_versions[LEDGER_EVENTS_TABLE] == 2
    assert res1.format_versions[TOMBSTONES_TABLE] == 2
    assert res2.format_versions == res1.format_versions
    assert wh.catalog_db.exists()


def test_generate_cdc_events_deterministic_and_zero_float() -> None:
    batch_a = generate_cdc_events(seed=42, count=50)
    batch_b = generate_cdc_events(seed=42, count=50)
    assert batch_a == batch_b
    assert len(batch_a) == 50
    reject_nested_floats(batch_a)

    ids = [str(ev["event_id"]) for ev in batch_a]
    assert "evt-0001-upd-stale" in ids
    assert "evt-0002-late-resurrect" in ids
    assert ids.count("evt-0003-dup") == 2


def test_generate_skew_datasets_exact_ratio_and_decimal_schema() -> None:
    fact, dim = generate_skew_datasets(seed=42, fact_rows=10_000, dim_rows=100)
    assert fact.num_rows == 10_000
    assert dim.num_rows == 100
    assert fact.schema.field("amount_decimal").type == pa.decimal128(18, 4)

    hot_mask = pc.equal(fact["customer_key"], "CUST-WHALE-0001")
    hot_count = pc.sum(hot_mask).as_py()
    assert hot_count == 9_000
