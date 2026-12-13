"""Low-cardinality OTel/Prometheus metrics and W3C TraceContext JSON logging (POP_T_048)."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from datetime import UTC, datetime
from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, ConfigDict

from sis_kit.cdc.models import CdcBatchReport
from sis_kit.rescue.models import SmallFileCompactionResult
from sis_kit.shield.decimal_guard import parse_decimal_18_4, reject_nested_floats
from sis_kit.wap.models import WapRunResult

FORBIDDEN_HIGH_CARDINALITY_LABELS: frozenset[str] = frozenset(
    {
        "entity_pk",
        "event_id",
        "run_id",
        "tx_id",
        "customer_key",
        "snapshot_id",
        "branch_name",
        "trace_id",
        "span_id",
    }
)

ALLOWED_METRIC_LABELS: frozenset[str] = frozenset(
    {"table", "operation", "status", "engine", "scenario"}
)

REDACTED_LOG_KEYS: frozenset[str] = frozenset(
    {"cpf", "cnpj", "email", "phone", "token", "secret", "password", "api_key"}
)

_TRACEPARENT_RE = re.compile(r"^00-([0-9a-f]{32})-([0-9a-f]{16})-[0-9a-f]{2}$")


class HighCardinalityLabelError(ValueError):
    """Raised when a forbidden or unbounded label key/value is supplied to OTel metrics."""


def validate_low_cardinality_labels(labels: Mapping[str, str]) -> dict[str, str]:
    """Enforce POP_T_048 low-cardinality label whitelist and value bounds."""
    clean: dict[str, str] = {}
    for raw_k, raw_v in sorted(labels.items()):
        key = str(raw_k).strip()
        val = str(raw_v).strip()
        if key in FORBIDDEN_HIGH_CARDINALITY_LABELS:
            raise HighCardinalityLabelError(
                f"High-cardinality label '{key}' is forbidden by POP_T_048."
            )
        if key not in ALLOWED_METRIC_LABELS:
            raise HighCardinalityLabelError(
                f"Label '{key}' is not in ALLOWED_METRIC_LABELS={sorted(ALLOWED_METRIC_LABELS)}."
            )
        if not val or len(val) > 64:
            raise HighCardinalityLabelError(
                f"Label '{key}' value must be 1..64 characters, got length {len(val)}."
            )
        clean[key] = val
    return clean


class MetricSample(BaseModel):
    """Immutable low-cardinality metric sample with DECIMAL(18,4) value."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    name: str
    metric_type: Literal["counter", "gauge"]
    value_decimal: Decimal
    labels: dict[str, str]
    help_text: str


class LowCardinalityMetricsRegistry:
    """In-memory OTel/Prometheus metrics registry strictly guarded against high cardinality."""

    def __init__(self) -> None:
        self._store: dict[tuple[str, str, tuple[tuple[str, str], ...]], MetricSample] = {}

    def inc_counter(
        self,
        name: str,
        amount: Decimal | int | str,
        *,
        labels: Mapping[str, str],
        help_text: str = "",
    ) -> None:
        """Increment a counter metric in DECIMAL(18,4) with low-cardinality labels."""
        clean_labels = validate_low_cardinality_labels(labels)
        delta = parse_decimal_18_4(amount)
        if delta < Decimal("0.0000"):
            raise ValueError("Counter increment must be non-negative.")
        key = (name, "counter", tuple(sorted(clean_labels.items())))
        prev = self._store.get(key)
        new_val = (prev.value_decimal if prev is not None else Decimal("0.0000")) + delta
        self._store[key] = MetricSample(
            name=name,
            metric_type="counter",
            value_decimal=parse_decimal_18_4(new_val),
            labels=clean_labels,
            help_text=help_text or (prev.help_text if prev is not None else name),
        )

    def set_gauge(
        self,
        name: str,
        value: Decimal | int | str,
        *,
        labels: Mapping[str, str],
        help_text: str = "",
    ) -> None:
        """Set a gauge metric in DECIMAL(18,4) with low-cardinality labels."""
        clean_labels = validate_low_cardinality_labels(labels)
        val = parse_decimal_18_4(value)
        key = (name, "gauge", tuple(sorted(clean_labels.items())))
        prev = self._store.get(key)
        self._store[key] = MetricSample(
            name=name,
            metric_type="gauge",
            value_decimal=val,
            labels=clean_labels,
            help_text=help_text or (prev.help_text if prev is not None else name),
        )

    def record_cdc_batch(
        self,
        report: CdcBatchReport,
        *,
        table: str = "ledger_events_silver",
        engine: str = "pyiceberg",
    ) -> None:
        """Record low-cardinality CDC batch counters and active row gauge."""
        base = {"table": table, "engine": engine, "operation": "cdc_ingest"}
        self.inc_counter(
            "sis_cdc_events_total",
            report.upserted,
            labels={**base, "status": "upserted"},
            help_text="Total CDC events processed by status",
        )
        self.inc_counter(
            "sis_cdc_events_total",
            report.deleted,
            labels={**base, "status": "deleted"},
            help_text="Total CDC events processed by status",
        )
        self.inc_counter(
            "sis_cdc_dlq_total",
            report.poison_pills_dlq + report.late_watermark_dlq,
            labels={**base, "status": "quarantined"},
            help_text="Total CDC events routed to DLQ",
        )
        self.set_gauge(
            "sis_table_active_rows",
            report.active_row_count,
            labels={"table": table, "engine": engine},
            help_text="Current active rows on table main branch",
        )

    def record_wap_run(
        self,
        result: WapRunResult,
        *,
        table: str = "ledger_events_silver",
    ) -> None:
        """Record low-cardinality WAP promotion/freeze outcome."""
        status = "promoted" if result.promoted else "frozen"
        self.inc_counter(
            "sis_wap_runs_total",
            1,
            labels={"table": table, "operation": "wap_gate", "status": status},
            help_text="Total Write-Audit-Publish runs by status",
        )

    def record_compaction(
        self,
        result: SmallFileCompactionResult,
        *,
        table: str = "ledger_events_silver",
    ) -> None:
        """Record low-cardinality Iceberg compaction file-reduction ratio."""
        self.set_gauge(
            "sis_compaction_reduction_ratio",
            result.reduction_ratio,
            labels={
                "table": table,
                "scenario": "small_files",
                "status": "pass" if result.parity_ok else "fail",
            },
            help_text="Iceberg active data-file reduction ratio after compaction",
        )

    def samples(self) -> tuple[MetricSample, ...]:
        """Return deterministically sorted metric samples."""
        return tuple(self._store[k] for k in sorted(self._store))

    def export_prometheus_text(self) -> str:
        """Render Prometheus text exposition format with zero float coercion."""
        lines: list[str] = []
        seen_headers: set[str] = set()
        for sample in self.samples():
            if sample.name not in seen_headers:
                lines.append(f"# HELP {sample.name} {sample.help_text}")
                lines.append(f"# TYPE {sample.name} {sample.metric_type}")
                seen_headers.add(sample.name)
            label_str = ",".join(f'{k}="{v}"' for k, v in sorted(sample.labels.items()))
            lines.append(f"{sample.name}{{{label_str}}} {sample.value_decimal}")
        return ("\n".join(lines) + "\n") if lines else ""

    def export_otlp_json(self) -> dict[str, object]:
        """Render OTel-compatible resource/scope metric payload without floats."""
        metrics_list: list[dict[str, object]] = [
            {
                "name": s.name,
                "type": s.metric_type,
                "value_decimal": str(s.value_decimal),
                "attributes": dict(s.labels),
            }
            for s in self.samples()
        ]
        return {
            "resource": {"service.name": "streaming-iceberg-spark-wap-rescue-kit"},
            "metrics": metrics_list,
        }


class StructuredTraceLogger:
    """Formats W3C TraceContext-correlated JSON logs with automatic PII redaction."""

    @staticmethod
    def parse_traceparent(traceparent: str | None) -> tuple[str, str]:
        """Extract (trace_id, span_id) from W3C traceparent or return zeroed fallback."""
        if traceparent:
            match = _TRACEPARENT_RE.match(traceparent.strip().lower())
            if match:
                return match.group(1), match.group(2)
        return "0" * 32, "0" * 16

    @classmethod
    def format_log_json(
        cls,
        level: str,
        message: str,
        *,
        service_name: str = "sis-kit",
        traceparent: str | None = None,
        attributes: Mapping[str, object] | None = None,
    ) -> str:
        """Emit single-line JSON log with trace_id, span_id, and redacted sensitive attributes."""
        trace_id, span_id = cls.parse_traceparent(traceparent)
        safe_attrs: dict[str, object] = {}
        if attributes:
            reject_nested_floats(dict(attributes))
            for k, v in sorted(attributes.items()):
                key_str = str(k)
                safe_attrs[key_str] = (
                    "[REDACTED]" if key_str.lower() in REDACTED_LOG_KEYS else v
                )
        record: dict[str, object] = {
            "timestamp": datetime.now(tz=UTC).isoformat(),
            "level": level.upper(),
            "service.name": service_name,
            "trace_id": trace_id,
            "span_id": span_id,
            "message": message,
            "attributes": safe_attrs,
        }
        return json.dumps(record, separators=(",", ":"), default=str)
