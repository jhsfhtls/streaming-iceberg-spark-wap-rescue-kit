"""Offline $0 invariant eval harness exporting C.O.R.E.-compatible JSON scorecards."""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict

from sis_kit.cdc import CdcIcebergStreamIngestor, DeterministicCdcSource
from sis_kit.observability import HighCardinalityLabelError, LowCardinalityMetricsRegistry
from sis_kit.rescue import RescueBenchmarkSuite
from sis_kit.shield.client_path_shield import ClientPathShield
from sis_kit.shield.decimal_guard import parse_decimal_18_4, reject_nested_floats
from sis_kit.wap import WapAuditSuite, WapBranchGovernor
from sis_kit.warehouse import LEDGER_EVENTS_TABLE, TOMBSTONES_TABLE, LocalIcebergWarehouse

BASE_TS_MS = 1_735_000_000_000


class EvalCaseResult(BaseModel):
    """Single deterministic eval case compatible with core/scripts/evals/engine.py."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str
    name: str
    rule_target: str
    score: Decimal
    status: Literal["PASS", "FAIL"]
    diagnostic: str


class CoreEvalSuiteResult(BaseModel):
    """Aggregate offline eval scorecard matching C.O.R.E. engine.py summary shape."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    mode: str = "deterministic"
    model: str = "deterministic_local"
    cost_usd: Decimal = Decimal("0.0000")
    total_cases: int
    passed_cases: int
    adherence_rate: Decimal
    cases: tuple[EvalCaseResult, ...]
    telemetry_metrics_count: int


class SisEvalHarness:
    """Executes deterministic $0 offline invariant checks across CDC, WAP, Rescue, and OTel."""

    def __init__(
        self,
        *,
        odcs_yaml: Path = Path("catalog/iceberg_odcs_contracts.yaml"),
        rescue_yaml: Path = Path("catalog/rescue_benchmarks.yaml"),
    ) -> None:
        self.odcs_yaml = odcs_yaml
        self.rescue_yaml = rescue_yaml

    def _eval_cdc_invariants(
        self, root: Path, shield: ClientPathShield, registry: LowCardinalityMetricsRegistry
    ) -> EvalCaseResult:
        wh = LocalIcebergWarehouse(root / "c", shield=shield)
        wh.bootstrap()
        ingestor = CdcIcebergStreamIngestor(wh)
        events = DeterministicCdcSource(seed=42, count=200).read_batch()
        report = ingestor.ingest_batch(events)
        registry.record_cdc_batch(report)

        cat = wh.get_catalog()
        active_pks = {
            r["entity_pk"]
            for r in cat.load_table(LEDGER_EVENTS_TABLE).scan().to_arrow().to_pylist()
        }
        tomb_pks = {
            r["entity_pk"]
            for r in cat.load_table(TOMBSTONES_TABLE).scan().to_arrow().to_pylist()
        }
        ok = (
            report.deduplicated == 1
            and "ENT-0002" not in active_pks
            and "ENT-0002" in tomb_pks
            and report.poison_pills_dlq == 0
        )
        return EvalCaseResult(
            id="EVAL-CDC-001",
            name="Out-of-Order CDC Watermark & Zero Tombstone Resurrection",
            rule_target="POP_T_014",
            score=Decimal("1.0000") if ok else Decimal("0.0000"),
            status="PASS" if ok else "FAIL",
            diagnostic=(
                f"active_rows={report.active_row_count}, dedup={report.deduplicated}, "
                f"ignored_stale={report.ignored_stale}"
            ),
        )

    def _eval_wap_and_timetravel(
        self, root: Path, shield: ClientPathShield, registry: LowCardinalityMetricsRegistry
    ) -> tuple[EvalCaseResult, EvalCaseResult]:
        wh = LocalIcebergWarehouse(root / "w", shield=shield)
        wh.bootstrap()
        suite = WapAuditSuite.from_odcs_yaml(self.odcs_yaml)
        gov = WapBranchGovernor(wh, audit_suite=suite)

        healthy = [
            {
                "entity_pk": f"EV-{i:03d}",
                "event_id": f"e-ok-{i}",
                "op": "c",
                "source_ts_ms": BASE_TS_MS + i * 100,
                "lsn": i,
                "amount_decimal": "100.0000",
                "partition_key": "2026-12-13",
            }
            for i in range(1, 5)
        ]
        r1 = gov.run_wap_batch(healthy, run_id="eval1", expected_total_decimal=Decimal("400.0000"))
        registry.record_wap_run(r1)

        poisoned = list(healthy)
        poisoned[1] = {**poisoned[1], "entity_pk": "EV-001"}
        r_bad = gov.run_wap_batch(poisoned, run_id="eval_bad")
        registry.record_wap_run(r_bad)

        wap_ok = (
            r1.promoted is True
            and r_bad.promoted is False
            and r_bad.main_snapshot_id_after == r1.branch_snapshot_id
        )
        wap_case = EvalCaseResult(
            id="EVAL-WAP-002",
            name="Atomic WAP Gate Blocks Poisoned Batch Without Touching Main",
            rule_target="POP_T_074",
            score=Decimal("1.0000") if wap_ok else Decimal("0.0000"),
            status="PASS" if wap_ok else "FAIL",
            diagnostic=f"r1_promoted={r1.promoted}, r_bad_promoted={r_bad.promoted}",
        )

        batch2 = [
            {**row, "event_id": f"e-ok2-{idx}", "amount_decimal": "200.0000"}
            for idx, row in enumerate(healthy, start=1)
        ]
        r2 = gov.run_wap_batch(batch2, run_id="eval2", expected_total_decimal=Decimal("800.0000"))
        rb = gov.rollback_to_snapshot(r1.branch_snapshot_id)
        tt_ok = (
            r2.promoted is True
            and rb.target_snapshot_id == r1.branch_snapshot_id
            and rb.elapsed_ms < Decimal("1000.0000")
            and rb.active_total_decimal == Decimal("400.0000")
        )
        tt_case = EvalCaseResult(
            id="EVAL-TT-003",
            name="Sub-Second Iceberg v2 Time-Travel Rollback Integrity",
            rule_target="POP_T_143",
            score=Decimal("1.0000") if tt_ok else Decimal("0.0000"),
            status="PASS" if tt_ok else "FAIL",
            diagnostic=f"elapsed_ms={rb.elapsed_ms}, restored_total={rb.active_total_decimal}",
        )
        return wap_case, tt_case

    def _eval_rescue_suite(
        self,
        root: Path,
        shield: ClientPathShield,
        registry: LowCardinalityMetricsRegistry,
        *,
        small_file_count: int,
        skew_fact_rows: int,
    ) -> EvalCaseResult:
        wh = LocalIcebergWarehouse(root / "r", shield=shield)
        suite = RescueBenchmarkSuite.from_yaml(self.rescue_yaml)
        scorecard = suite.run_all(
            wh,
            fact_rows_override=skew_fact_rows,
            small_file_count_override=small_file_count,
        )
        registry.record_compaction(scorecard.small_files)
        ok = scorecard.all_gates_passed
        return EvalCaseResult(
            id="EVAL-RESCUE-004",
            name="Cluster Rescue Compaction >=10x, Skew Salting & Concurrency Parity",
            rule_target="POP_B_180",
            score=Decimal("1.0000") if ok else Decimal("0.0000"),
            status="PASS" if ok else "FAIL",
            diagnostic=(
                f"file_ratio={scorecard.small_files.reduction_ratio}, "
                f"skew_after={scorecard.skew_join.skew_ratio_after}, "
                f"commits={scorecard.optimistic_concurrency.total_commits_succeeded}"
            ),
        )

    @staticmethod
    def _eval_otel_cardinality(registry: LowCardinalityMetricsRegistry) -> EvalCaseResult:
        rejected_high_card = False
        try:
            registry.inc_counter("bad_metric", 1, labels={"entity_pk": "ENT-1"})
        except HighCardinalityLabelError:
            rejected_high_card = True

        samples = registry.samples()
        prom = registry.export_prometheus_text()
        otlp = registry.export_otlp_json()
        reject_nested_floats(otlp)
        ok = rejected_high_card and len(samples) >= 4 and "sis_cdc_events_total" in prom
        return EvalCaseResult(
            id="EVAL-OTEL-005",
            name="Low-Cardinality OTel Metrics Guard & Zero-Float Telemetry",
            rule_target="POP_T_048",
            score=Decimal("1.0000") if ok else Decimal("0.0000"),
            status="PASS" if ok else "FAIL",
            diagnostic=f"high_card_blocked={rejected_high_card}, metrics_count={len(samples)}",
        )

    def run_all(
        self,
        warehouse: LocalIcebergWarehouse,
        *,
        small_file_count: int = 500,
        skew_fact_rows: int = 10_000,
    ) -> CoreEvalSuiteResult:
        """Execute all 5 offline $0 invariant cases and return C.O.R.E.-compatible scorecard."""
        eval_root = warehouse.shield.validate_output_path(
            warehouse.warehouse_root / "ev", allow_operations_client=False
        )
        registry = LowCardinalityMetricsRegistry()

        c1 = self._eval_cdc_invariants(eval_root, warehouse.shield, registry)
        c2, c3 = self._eval_wap_and_timetravel(eval_root, warehouse.shield, registry)
        c4 = self._eval_rescue_suite(
            eval_root,
            warehouse.shield,
            registry,
            small_file_count=small_file_count,
            skew_fact_rows=skew_fact_rows,
        )
        c5 = self._eval_otel_cardinality(registry)

        cases = (c1, c2, c3, c4, c5)
        passed = sum(1 for c in cases if c.status == "PASS")
        rate = parse_decimal_18_4(Decimal(passed) / Decimal(len(cases)))
        return CoreEvalSuiteResult(
            total_cases=len(cases),
            passed_cases=passed,
            adherence_rate=rate,
            cases=cases,
            telemetry_metrics_count=len(registry.samples()),
        )

    @staticmethod
    def export_core_eval_json(
        result: CoreEvalSuiteResult,
        output_path: Path,
        *,
        shield: ClientPathShield,
    ) -> Path:
        """Persist C.O.R.E.-compatible eval summary as UTF-8 LF JSON (zero float)."""
        validated = shield.validate_output_path(output_path)
        validated.parent.mkdir(parents=True, exist_ok=True)
        payload = result.model_dump(mode="json")
        reject_nested_floats(payload)
        encoded = (json.dumps(payload, indent=2, sort_keys=True) + "\n").encode("utf-8")
        validated.write_bytes(encoded)
        return validated
