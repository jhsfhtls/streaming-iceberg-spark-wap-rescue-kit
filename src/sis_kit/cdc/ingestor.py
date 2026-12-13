"""CdcIcebergStreamIngestor: out-of-order watermark, LSN ordering, tombstones & Iceberg v2 merge."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal

import pyarrow as pa
from pydantic import ValidationError

from sis_kit.cdc.adapters import DeadLetterSink
from sis_kit.cdc.models import CdcBatchReport, CdcEvent, DeadLetterRecord
from sis_kit.shield.decimal_guard import (
    DecimalPrecisionError,
    FloatForbiddenError,
    parse_decimal_18_4,
    reject_nested_floats,
)
from sis_kit.warehouse import LEDGER_EVENTS_TABLE, TOMBSTONES_TABLE, LocalIcebergWarehouse

ACTIVE_ARROW_SCHEMA = pa.schema(
    [
        pa.field("entity_pk", pa.string(), nullable=False),
        pa.field("event_id", pa.string(), nullable=False),
        pa.field("op", pa.string(), nullable=False),
        pa.field("source_ts_ms", pa.int64(), nullable=False),
        pa.field("lsn", pa.int64(), nullable=False),
        pa.field("amount_decimal", pa.decimal128(18, 4), nullable=False),
        pa.field("partition_key", pa.string(), nullable=False),
    ]
)

TOMBSTONE_ARROW_SCHEMA = pa.schema(
    [
        pa.field("entity_pk", pa.string(), nullable=False),
        pa.field("deleted_source_ts_ms", pa.int64(), nullable=False),
        pa.field("deleted_lsn", pa.int64(), nullable=False),
        pa.field("deleted_event_id", pa.string(), nullable=False),
    ]
)


@dataclass(frozen=True)
class _ActiveRow:
    entity_pk: str
    event_id: str
    op: str
    source_ts_ms: int
    lsn: int
    amount_decimal: Decimal
    partition_key: str

    def to_dict(self) -> dict[str, object]:
        return {
            "entity_pk": self.entity_pk,
            "event_id": self.event_id,
            "op": self.op,
            "source_ts_ms": self.source_ts_ms,
            "lsn": self.lsn,
            "amount_decimal": self.amount_decimal,
            "partition_key": self.partition_key,
        }


@dataclass(frozen=True)
class _TombstoneRow:
    entity_pk: str
    deleted_source_ts_ms: int
    deleted_lsn: int
    deleted_event_id: str

    def to_dict(self) -> dict[str, object]:
        return {
            "entity_pk": self.entity_pk,
            "deleted_source_ts_ms": self.deleted_source_ts_ms,
            "deleted_lsn": self.deleted_lsn,
            "deleted_event_id": self.deleted_event_id,
        }


class CdcIcebergStreamIngestor:
    """Ingests out-of-order CDC batches into Apache Iceberg v2 with watermark & tombstones."""

    def __init__(
        self,
        warehouse: LocalIcebergWarehouse,
        *,
        watermark_delay_ms: int = 300_000,
        dlq_sink: DeadLetterSink | None = None,
    ) -> None:
        if watermark_delay_ms < 0:
            raise ValueError("watermark_delay_ms must be non-negative.")
        self.warehouse = warehouse
        self.watermark_delay_ms = watermark_delay_ms
        self.dlq_sink = dlq_sink or DeadLetterSink(shield=warehouse.shield)

    def _load_state(
        self,
    ) -> tuple[dict[str, _ActiveRow], dict[str, _TombstoneRow], int]:
        catalog = self.warehouse.get_catalog()
        active_tbl = catalog.load_table(LEDGER_EVENTS_TABLE)
        tomb_tbl = catalog.load_table(TOMBSTONES_TABLE)

        active_map: dict[str, _ActiveRow] = {}
        hwm = 0
        for row in active_tbl.scan().to_arrow().to_pylist():
            ts = int(row["source_ts_ms"])
            hwm = max(hwm, ts)
            pk = str(row["entity_pk"])
            active_map[pk] = _ActiveRow(
                entity_pk=pk,
                event_id=str(row["event_id"]),
                op=str(row["op"]),
                source_ts_ms=ts,
                lsn=int(row["lsn"]),
                amount_decimal=parse_decimal_18_4(row["amount_decimal"]),
                partition_key=str(row["partition_key"]),
            )

        tomb_map: dict[str, _TombstoneRow] = {}
        for row in tomb_tbl.scan().to_arrow().to_pylist():
            ts = int(row["deleted_source_ts_ms"])
            hwm = max(hwm, ts)
            pk = str(row["entity_pk"])
            tomb_map[pk] = _TombstoneRow(
                entity_pk=pk,
                deleted_source_ts_ms=ts,
                deleted_lsn=int(row["deleted_lsn"]),
                deleted_event_id=str(row["deleted_event_id"]),
            )
        return active_map, tomb_map, hwm

    @staticmethod
    def _validate_and_dedup(
        raw_events: Sequence[Mapping[str, object]],
    ) -> tuple[list[CdcEvent], list[DeadLetterRecord], int]:
        dlq_records: list[DeadLetterRecord] = []
        valid_events: list[CdcEvent] = []
        seen_ids: set[str] = set()
        deduplicated = 0

        for raw in raw_events:
            payload = {str(k): v for k, v in raw.items()}
            try:
                reject_nested_floats(payload)
                event = CdcEvent.model_validate(payload)
            except (FloatForbiddenError, DecimalPrecisionError, ValidationError) as exc:
                dlq_records.append(
                    DeadLetterRecord(
                        reason="poison_pill",
                        error_detail=str(exc),
                        raw_payload=payload,
                    )
                )
                continue

            if event.event_id in seen_ids:
                deduplicated += 1
                continue
            seen_ids.add(event.event_id)
            valid_events.append(event)

        return valid_events, dlq_records, deduplicated

    @staticmethod
    def _collapse_per_pk(events: Sequence[CdcEvent]) -> tuple[dict[str, CdcEvent], int]:
        winners: dict[str, CdcEvent] = {}
        stale_in_batch = 0
        for ev in events:
            current = winners.get(ev.entity_pk)
            if current is None:
                winners[ev.entity_pk] = ev
                continue
            ev_rank = (ev.source_ts_ms, ev.lsn, 1 if ev.op == "d" else 0)
            cur_rank = (current.source_ts_ms, current.lsn, 1 if current.op == "d" else 0)
            if ev_rank > cur_rank:
                winners[ev.entity_pk] = ev
            stale_in_batch += 1
        return winners, stale_in_batch

    def ingest_batch(self, raw_events: Sequence[Mapping[str, object]]) -> CdcBatchReport:
        """Process one CDC micro-batch atomically into local Iceberg v2 tables."""
        active_map, tomb_map, current_hwm = self._load_state()
        valid_events, dlq_records, deduplicated = self._validate_and_dedup(raw_events)
        poison_pills_dlq = len(dlq_records)

        effective_hwm = max(
            [current_hwm, *(ev.source_ts_ms for ev in valid_events)],
            default=current_hwm,
        )
        watermark_cutoff = max(0, effective_hwm - self.watermark_delay_ms)

        on_time_events: list[CdcEvent] = []
        late_watermark_dlq = 0
        for ev in valid_events:
            if effective_hwm > self.watermark_delay_ms and ev.source_ts_ms < watermark_cutoff:
                late_watermark_dlq += 1
                dlq_records.append(
                    DeadLetterRecord(
                        reason="late_watermark",
                        error_detail=(
                            f"source_ts_ms={ev.source_ts_ms} < watermark_cutoff={watermark_cutoff}"
                        ),
                        raw_payload=ev.model_dump(mode="json"),
                    )
                )
            else:
                on_time_events.append(ev)

        if dlq_records:
            self.dlq_sink.write_records(dlq_records)

        winners, ignored_stale = self._collapse_per_pk(on_time_events)
        upserted = 0
        deleted = 0
        active_changed = False
        tomb_changed = False

        for pk in sorted(winners):
            ev = winners[pk]
            tomb = tomb_map.get(pk)
            if tomb is not None and ev.order_key <= (tomb.deleted_source_ts_ms, tomb.deleted_lsn):
                ignored_stale += 1
                continue

            cur = active_map.get(pk)
            if cur is not None:
                cur_key = (cur.source_ts_ms, cur.lsn)
                is_same_key_delete = ev.op == "d" and ev.order_key == cur_key
                if ev.order_key < cur_key or (ev.order_key == cur_key and not is_same_key_delete):
                    ignored_stale += 1
                    continue

            if ev.op == "d":
                if pk in active_map:
                    del active_map[pk]
                    active_changed = True
                tomb_map[pk] = _TombstoneRow(
                    entity_pk=pk,
                    deleted_source_ts_ms=ev.source_ts_ms,
                    deleted_lsn=ev.lsn,
                    deleted_event_id=ev.event_id,
                )
                tomb_changed = True
                deleted += 1
            else:
                active_map[pk] = _ActiveRow(
                    entity_pk=pk,
                    event_id=ev.event_id,
                    op=ev.op,
                    source_ts_ms=ev.source_ts_ms,
                    lsn=ev.lsn,
                    amount_decimal=ev.amount_decimal,
                    partition_key=ev.partition_key,
                )
                active_changed = True
                upserted += 1

        catalog = self.warehouse.get_catalog()
        active_tbl = catalog.load_table(LEDGER_EVENTS_TABLE)
        tomb_tbl = catalog.load_table(TOMBSTONES_TABLE)

        if active_changed:
            active_rows = [active_map[k].to_dict() for k in sorted(active_map)]
            active_tbl.overwrite(pa.Table.from_pylist(active_rows, schema=ACTIVE_ARROW_SCHEMA))
        if tomb_changed:
            tomb_rows = [tomb_map[k].to_dict() for k in sorted(tomb_map)]
            tomb_tbl.overwrite(pa.Table.from_pylist(tomb_rows, schema=TOMBSTONE_ARROW_SCHEMA))

        refreshed_active = catalog.load_table(LEDGER_EVENTS_TABLE)
        snap = refreshed_active.current_snapshot()
        snapshot_id = int(snap.snapshot_id) if snap is not None else None
        total_dec = sum(
            (row.amount_decimal for row in active_map.values()),
            Decimal("0.0000"),
        )

        return CdcBatchReport(
            received=len(raw_events),
            deduplicated=deduplicated,
            poison_pills_dlq=poison_pills_dlq,
            late_watermark_dlq=late_watermark_dlq,
            ignored_stale=ignored_stale,
            upserted=upserted,
            deleted=deleted,
            active_row_count=len(active_map),
            active_total_decimal=total_dec,
            high_watermark_ms=effective_hwm,
            snapshot_id=snapshot_id,
        )
