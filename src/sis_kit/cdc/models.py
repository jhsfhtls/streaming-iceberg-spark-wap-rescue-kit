"""Strict Pydantic v2 models for CDC envelopes, DLQ records, and batch reports."""

from __future__ import annotations

from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, StrictInt, StrictStr, field_validator

from sis_kit.shield.decimal_guard import parse_decimal_18_4

CdcOp = Literal["c", "u", "d", "r"]


class CdcEvent(BaseModel):
    """Canonical Debezium-style CDC event with strict DECIMAL(18,4) validation."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    event_id: StrictStr = Field(min_length=1)
    op: CdcOp
    entity_pk: StrictStr = Field(min_length=1)
    source_ts_ms: StrictInt = Field(ge=0)
    lsn: StrictInt = Field(ge=0)
    amount_decimal: Decimal
    partition_key: StrictStr = Field(min_length=1)
    traceparent: StrictStr | None = None

    @field_validator("amount_decimal", mode="before")
    @classmethod
    def _validate_amount_decimal(cls, value: object) -> Decimal:
        return parse_decimal_18_4(value)

    @property
    def order_key(self) -> tuple[int, int]:
        """Return total ordering key (source_ts_ms, lsn)."""
        return (self.source_ts_ms, self.lsn)


class DeadLetterRecord(BaseModel):
    """Quarantined CDC payload routed to the Dead Letter Queue (POP_T_014 / POP_T_074)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    reason: StrictStr = Field(min_length=1)
    error_detail: StrictStr = Field(min_length=1)
    raw_payload: dict[str, object]


class CdcBatchReport(BaseModel):
    """Deterministic outcome summary for a single CDC micro-batch."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    received: int
    deduplicated: int
    poison_pills_dlq: int
    late_watermark_dlq: int
    ignored_stale: int
    upserted: int
    deleted: int
    active_row_count: int
    active_total_decimal: Decimal
    high_watermark_ms: int
    snapshot_id: int | None = None
