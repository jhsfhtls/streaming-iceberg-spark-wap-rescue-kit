"""Unit tests for low-cardinality OTel telemetry, structured logs, and C.O.R.E. eval harness."""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

from sis_kit.cdc.models import CdcBatchReport
from sis_kit.evals import SisEvalHarness
from sis_kit.observability import LowCardinalityMetricsRegistry, StructuredTraceLogger
from sis_kit.rescue.models import SmallFileCompactionResult
from sis_kit.shield import ClientPathShield, reject_nested_floats
from sis_kit.warehouse import LocalIcebergWarehouse


def test_metrics_registry_exports_prometheus_and_zero_float_otlp() -> None:
    registry = LowCardinalityMetricsRegistry()
    report = CdcBatchReport(
        received=10,
        deduplicated=1,
        poison_pills_dlq=0,
        late_watermark_dlq=0,
        ignored_stale=1,
        upserted=7,
        deleted=1,
        active_row_count=7,
        active_total_decimal=Decimal("700.0000"),
        high_watermark_ms=1_735_000_000_000,
        snapshot_id=123,
    )
    registry.record_cdc_batch(report)
    registry.record_compaction(
        SmallFileCompactionResult(
            files_before=500,
            files_after=1,
            reduction_ratio=Decimal("500.0000"),
            snapshots_before=5,
            snapshots_after=2,
            snapshots_expired=3,
            scan_ms_before=Decimal("10.0000"),
            scan_ms_after=Decimal("1.0000"),
            rows_before=1000,
            rows_after=1000,
            sum_decimal_before=Decimal("5000.0000"),
            sum_decimal_after=Decimal("5000.0000"),
            parity_ok=True,
        )
    )

    prom = registry.export_prometheus_text()
    assert "# TYPE sis_cdc_events_total counter" in prom
    assert "# TYPE sis_compaction_reduction_ratio gauge" in prom
    assert 'status="upserted"' in prom

    otlp = registry.export_otlp_json()
    reject_nested_floats(otlp)


def test_structured_trace_logger_parses_traceparent_and_redacts_pii() -> None:
    line = StructuredTraceLogger.format_log_json(
        "info",
        "cdc batch processed",
        traceparent="00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        attributes={"table": "ledger_events_silver", "cpf": "123.456.789-00", "token": "secret"},
    )
    parsed = json.loads(line)
    assert parsed["trace_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert parsed["span_id"] == "00f067aa0ba902b7"
    assert parsed["attributes"]["cpf"] == "[REDACTED]"
    assert parsed["attributes"]["token"] == "[REDACTED]"
    assert parsed["attributes"]["table"] == "ledger_events_silver"


def test_sis_eval_harness_runs_offline_and_exports_core_json(tmp_path: Path) -> None:
    shield = ClientPathShield(state_root=tmp_path / "s")
    wh = LocalIcebergWarehouse(tmp_path / "s" / "w", shield=shield)
    harness = SisEvalHarness()

    summary = harness.run_all(wh, small_file_count=50, skew_fact_rows=2_000)
    assert summary.mode == "deterministic"
    assert summary.cost_usd == Decimal("0.0000")
    assert summary.total_cases == 5
    assert summary.passed_cases == 5
    assert summary.adherence_rate == Decimal("1.0000")

    out_path = harness.export_core_eval_json(
        summary, tmp_path / "s" / "evals_summary.json", shield=shield
    )
    exported = json.loads(out_path.read_text(encoding="utf-8"))
    reject_nested_floats(exported)
    assert exported["total_cases"] == 5
    assert exported["passed_cases"] == 5
    assert len(exported["cases"]) == 5
