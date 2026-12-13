"""Unit tests for Phase 01 CdcIcebergStreamIngestor, adapters, and Spark SQL planner."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import ValidationError

from sis_kit.cdc import (
    CdcEvent,
    CdcIcebergStreamIngestor,
    DeadLetterSink,
    DeterministicCdcSource,
    RedpandaProducerAdapter,
    SparkCdcMergePlanner,
)
from sis_kit.shield import ClientPathShield, FloatForbiddenError
from sis_kit.warehouse import LEDGER_EVENTS_TABLE, TOMBSTONES_TABLE, LocalIcebergWarehouse


def _make_ingestor(tmp_path: Path) -> tuple[LocalIcebergWarehouse, CdcIcebergStreamIngestor]:
    shield = ClientPathShield(state_root=tmp_path / "state")
    wh = LocalIcebergWarehouse(tmp_path / "state" / "warehouse", shield=shield)
    wh.bootstrap()
    dlq = DeadLetterSink(tmp_path / "state" / "dlq" / "cdc_dlq.jsonl", shield=shield)
    return wh, CdcIcebergStreamIngestor(wh, dlq_sink=dlq)


def test_cdc_event_rejects_float_bool_and_extra_fields() -> None:
    with pytest.raises(FloatForbiddenError):
        CdcEvent.model_validate(
            {
                "event_id": "e1",
                "op": "c",
                "entity_pk": "PK-1",
                "source_ts_ms": 1_735_000_000_000,
                "lsn": 1,
                "amount_decimal": 10.25,
                "partition_key": "2026-12-13",
            }
        )

    with pytest.raises(ValidationError):
        CdcEvent.model_validate(
            {
                "event_id": "e2",
                "op": "x",
                "entity_pk": "PK-1",
                "source_ts_ms": 1_735_000_000_000,
                "lsn": 1,
                "amount_decimal": "10.2500",
                "partition_key": "2026-12-13",
            }
        )


def test_same_timestamp_tie_breaks_by_lsn(tmp_path: Path) -> None:
    wh, ingestor = _make_ingestor(tmp_path)
    ts = 1_735_000_050_000
    report = ingestor.ingest_batch(
        [
            {
                "event_id": "e-high-lsn",
                "op": "u",
                "entity_pk": "ENT-TIE",
                "source_ts_ms": ts,
                "lsn": 200,
                "amount_decimal": "888.8800",
                "partition_key": "2026-12-13",
            },
            {
                "event_id": "e-low-lsn",
                "op": "u",
                "entity_pk": "ENT-TIE",
                "source_ts_ms": ts,
                "lsn": 100,
                "amount_decimal": "111.1100",
                "partition_key": "2026-12-13",
            },
        ]
    )
    assert report.active_row_count == 1
    assert report.active_total_decimal == Decimal("888.8800")

    rows = wh.get_catalog().load_table(LEDGER_EVENTS_TABLE).scan().to_arrow().to_pylist()
    assert rows[0]["lsn"] == 200
    assert rows[0]["amount_decimal"] == Decimal("888.8800")


def test_deterministic_seed42_ingestion_to_iceberg_v2(tmp_path: Path) -> None:
    wh, ingestor = _make_ingestor(tmp_path)
    events = DeterministicCdcSource(seed=42, count=200).read_batch()
    report = ingestor.ingest_batch(events)

    assert report.received == 200
    assert report.deduplicated == 1
    assert report.poison_pills_dlq == 0
    assert report.snapshot_id is not None

    cat = wh.get_catalog()
    active_rows = {
        r["entity_pk"]: r for r in cat.load_table(LEDGER_EVENTS_TABLE).scan().to_arrow().to_pylist()
    }
    tomb_rows = {
        r["entity_pk"]: r for r in cat.load_table(TOMBSTONES_TABLE).scan().to_arrow().to_pylist()
    }

    assert active_rows["ENT-0001"]["amount_decimal"] == Decimal("275.5000")
    assert "ENT-0002" not in active_rows
    assert "ENT-0002" in tomb_rows
    assert active_rows["ENT-0003"]["amount_decimal"] == Decimal("42.2500")

    table_sum = sum((r["amount_decimal"] for r in active_rows.values()), Decimal("0.0000"))
    assert table_sum == report.active_total_decimal


def test_spark_merge_planner_and_redpanda_dry_run() -> None:
    cfg = SparkCdcMergePlanner.build_spark_session_config(
        "s3://iceberg-warehouse/", rest_uri="http://127.0.0.1:8181"
    )
    assert cfg["spark.sql.adaptive.enabled"] == "true"
    assert cfg["spark.sql.catalog.sis_cat.type"] == "rest"

    tomb_sql, active_sql = SparkCdcMergePlanner.build_merge_into_sql()
    assert "MERGE INTO sis_silver.ledger_tombstones" in tomb_sql
    assert "MERGE INTO sis_silver.ledger_events_silver" in active_sql
    assert "DECIMAL(18,4)" in active_sql
    assert "d.deleted_source_ts_ms" in active_sql

    ev = CdcEvent(
        event_id="e-rp-1",
        op="c",
        entity_pk="ENT-9001",
        source_ts_ms=1_735_000_010_000,
        lsn=500,
        amount_decimal=Decimal("10.0000"),
        partition_key="2026-12-13",
        traceparent="00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
    )
    adapter = RedpandaProducerAdapter(dry_run=True)
    assert adapter.publish_batch([ev]) == 1
    env = adapter.sent_messages[0]
    assert env.key == "ENT-9001"
    assert env.headers["traceparent"] == ev.traceparent
    assert env.value["amount_decimal"] == "10.0000"
