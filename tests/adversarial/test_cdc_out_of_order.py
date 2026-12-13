"""Adversarial tests for cross-batch out-of-order CDC, tombstones, replay, and DLQ."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

from sis_kit.cdc import CdcIcebergStreamIngestor, DeadLetterSink
from sis_kit.shield import ClientPathShield
from sis_kit.warehouse import LEDGER_EVENTS_TABLE, LocalIcebergWarehouse

BASE_TS = 1_735_000_000_000


def _setup(
    tmp_path: Path,
) -> tuple[LocalIcebergWarehouse, CdcIcebergStreamIngestor, DeadLetterSink]:
    shield = ClientPathShield(state_root=tmp_path / "state")
    wh = LocalIcebergWarehouse(tmp_path / "state" / "warehouse", shield=shield)
    wh.bootstrap()
    dlq = DeadLetterSink(tmp_path / "state" / "dlq" / "cdc_dlq.jsonl", shield=shield)
    ingestor = CdcIcebergStreamIngestor(wh, watermark_delay_ms=10_000, dlq_sink=dlq)
    return wh, ingestor, dlq


def test_cross_batch_stale_update_never_overwrites_newer_state(tmp_path: Path) -> None:
    wh, ingestor, _ = _setup(tmp_path)
    r1 = ingestor.ingest_batch(
        [
            {
                "event_id": "e1-new",
                "op": "u",
                "entity_pk": "ENT-A",
                "source_ts_ms": BASE_TS + 5_000,
                "lsn": 20,
                "amount_decimal": "450.0000",
                "partition_key": "2026-12-13",
            }
        ]
    )
    assert r1.active_total_decimal == Decimal("450.0000")

    r2 = ingestor.ingest_batch(
        [
            {
                "event_id": "e1-stale",
                "op": "u",
                "entity_pk": "ENT-A",
                "source_ts_ms": BASE_TS + 3_000,
                "lsn": 10,
                "amount_decimal": "10.0000",
                "partition_key": "2026-12-13",
            }
        ]
    )
    assert r2.ignored_stale == 1
    assert r2.upserted == 0
    assert r2.active_total_decimal == Decimal("450.0000")

    rows = wh.get_catalog().load_table(LEDGER_EVENTS_TABLE).scan().to_arrow().to_pylist()
    assert len(rows) == 1
    assert rows[0]["amount_decimal"] == Decimal("450.0000")


def test_deleted_entity_cannot_be_resurrected_across_batches(tmp_path: Path) -> None:
    wh, ingestor, _ = _setup(tmp_path)
    ingestor.ingest_batch(
        [
            {
                "event_id": "e-del-create",
                "op": "c",
                "entity_pk": "ENT-ZOMBIE",
                "source_ts_ms": BASE_TS + 1_000,
                "lsn": 1,
                "amount_decimal": "100.0000",
                "partition_key": "2026-12-13",
            },
            {
                "event_id": "e-del-tomb",
                "op": "d",
                "entity_pk": "ENT-ZOMBIE",
                "source_ts_ms": BASE_TS + 5_000,
                "lsn": 5,
                "amount_decimal": "0.0000",
                "partition_key": "2026-12-13",
            },
        ]
    )

    r_late = ingestor.ingest_batch(
        [
            {
                "event_id": "e-late-upd",
                "op": "u",
                "entity_pk": "ENT-ZOMBIE",
                "source_ts_ms": BASE_TS + 4_000,
                "lsn": 4,
                "amount_decimal": "999.9900",
                "partition_key": "2026-12-13",
            },
            {
                "event_id": "e-late-ins",
                "op": "c",
                "entity_pk": "ENT-ZOMBIE",
                "source_ts_ms": BASE_TS + 5_000,
                "lsn": 5,
                "amount_decimal": "888.0000",
                "partition_key": "2026-12-13",
            },
        ]
    )
    assert r_late.active_row_count == 0
    assert r_late.active_total_decimal == Decimal("0.0000")
    assert r_late.ignored_stale == 2
    assert wh.get_catalog().load_table(LEDGER_EVENTS_TABLE).scan().to_arrow().num_rows == 0


def test_batch_replay_is_100_percent_idempotent(tmp_path: Path) -> None:
    _, ingestor, _ = _setup(tmp_path)
    batch = [
        {
            "event_id": "e-rep-1",
            "op": "c",
            "entity_pk": "ENT-R1",
            "source_ts_ms": BASE_TS + 2_000,
            "lsn": 10,
            "amount_decimal": "75.2500",
            "partition_key": "2026-12-13",
        }
    ]
    r1 = ingestor.ingest_batch(batch)
    r2 = ingestor.ingest_batch(batch)
    assert r1.upserted == 1
    assert r2.upserted == 0
    assert r2.deleted == 0
    assert r2.active_row_count == r1.active_row_count
    assert r2.active_total_decimal == r1.active_total_decimal


def test_watermark_expiry_and_poison_pills_routed_to_dlq(tmp_path: Path) -> None:
    _, ingestor, dlq = _setup(tmp_path)
    ingestor.ingest_batch(
        [
            {
                "event_id": "e-hwm",
                "op": "c",
                "entity_pk": "ENT-HWM",
                "source_ts_ms": BASE_TS + 50_000,
                "lsn": 50,
                "amount_decimal": "300.0000",
                "partition_key": "2026-12-13",
            }
        ]
    )

    report = ingestor.ingest_batch(
        [
            {
                "event_id": "e-too-late",
                "op": "c",
                "entity_pk": "ENT-LATE",
                "source_ts_ms": BASE_TS + 10_000,
                "lsn": 10,
                "amount_decimal": "50.0000",
                "partition_key": "2026-12-13",
            },
            {
                "event_id": "e-poison-float",
                "op": "c",
                "entity_pk": "ENT-BAD1",
                "source_ts_ms": BASE_TS + 50_500,
                "lsn": 51,
                "amount_decimal": 12.34,
                "partition_key": "2026-12-13",
            },
            {
                "event_id": "e-poison-op",
                "op": "z",
                "entity_pk": "ENT-BAD2",
                "source_ts_ms": BASE_TS + 50_600,
                "lsn": 52,
                "amount_decimal": "12.3400",
                "partition_key": "2026-12-13",
            },
            {
                "event_id": "e-poison-missing-pk",
                "op": "c",
                "source_ts_ms": BASE_TS + 50_700,
                "lsn": 53,
                "amount_decimal": "12.3400",
                "partition_key": "2026-12-13",
            },
            {
                "event_id": "e-good-sibling",
                "op": "c",
                "entity_pk": "ENT-GOOD",
                "source_ts_ms": BASE_TS + 51_000,
                "lsn": 54,
                "amount_decimal": "25.0000",
                "partition_key": "2026-12-13",
            },
        ]
    )
    assert report.late_watermark_dlq == 1
    assert report.poison_pills_dlq == 3
    assert report.upserted == 1
    assert report.active_row_count == 2
    assert report.active_total_decimal == Decimal("325.0000")

    dlq_records = dlq.read_all()
    assert len(dlq_records) == 4
    reasons = [r.reason for r in dlq_records]
    assert reasons.count("poison_pill") == 3
    assert reasons.count("late_watermark") == 1
