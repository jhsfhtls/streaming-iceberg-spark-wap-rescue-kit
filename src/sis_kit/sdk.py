"""Canonical Python SDK facade for streaming-iceberg-spark-wap-rescue-kit."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from decimal import Decimal
from pathlib import Path

from sis_kit.cdc import CdcBatchReport, CdcIcebergStreamIngestor, DeterministicCdcSource
from sis_kit.evals import CoreEvalSuiteResult, SisEvalHarness
from sis_kit.generators import generate_skew_datasets
from sis_kit.observability import LowCardinalityMetricsRegistry
from sis_kit.rescue import SkewedJoinSalter, SkewJoinRescueResult, SmallFileCompactor
from sis_kit.rescue.models import SmallFileCompactionResult
from sis_kit.shield import ClientPathShield, parse_decimal_18_4
from sis_kit.wap import (
    RollbackReport,
    SnapshotInfo,
    WapAuditSuite,
    WapBranchGovernor,
    WapRunResult,
)
from sis_kit.warehouse import LocalIcebergWarehouse, WarehouseBootstrapResult


class StreamingIcebergRescueKit:
    """Unified facade powering SDK, CLI (`sis`), FastAPI REST, and MCP (`sis-mcp`)."""

    def __init__(
        self,
        warehouse_root: Path | None = None,
        *,
        shield: ClientPathShield | None = None,
        odcs_yaml: Path = Path("catalog/iceberg_odcs_contracts.yaml"),
        rescue_yaml: Path = Path("catalog/rescue_benchmarks.yaml"),
    ) -> None:
        self.shield = shield or ClientPathShield()
        self.warehouse = LocalIcebergWarehouse(warehouse_root, shield=self.shield)
        self.odcs_yaml = odcs_yaml
        self.rescue_yaml = rescue_yaml
        self.metrics = LowCardinalityMetricsRegistry()
        self._bootstrapped = False

    def _ensure_bootstrapped(self) -> WarehouseBootstrapResult:
        res = self.warehouse.bootstrap()
        self._bootstrapped = True
        return res

    def bootstrap(self) -> WarehouseBootstrapResult:
        """Idempotently initialize the Iceberg v2 local warehouse."""
        return self._ensure_bootstrapped()

    def stream_cdc(
        self,
        raw_events: Sequence[Mapping[str, object]] | None = None,
        *,
        seed: int = 42,
        count: int = 200,
    ) -> CdcBatchReport:
        """Ingest a deterministic or custom out-of-order CDC batch into Iceberg v2."""
        self._ensure_bootstrapped()
        events = (
            list(raw_events)
            if raw_events is not None
            else DeterministicCdcSource(seed=seed, count=count).read_batch()
        )
        report = CdcIcebergStreamIngestor(self.warehouse).ingest_batch(events)
        self.metrics.record_cdc_batch(report)
        return report

    def wap_run(
        self,
        raw_rows: Sequence[Mapping[str, object]],
        *,
        run_id: str,
        expected_total_decimal: Decimal | str | int | None = None,
    ) -> WapRunResult:
        """Write batch to an isolated WAP branch, audit ODCS v3.1 gates, and promote iff green."""
        self._ensure_bootstrapped()
        suite = (
            WapAuditSuite.from_odcs_yaml(self.odcs_yaml)
            if self.odcs_yaml.exists()
            else WapAuditSuite()
        )
        gov = WapBranchGovernor(self.warehouse, audit_suite=suite)
        exp = (
            parse_decimal_18_4(expected_total_decimal)
            if expected_total_decimal is not None
            else None
        )
        result = gov.run_wap_batch(raw_rows, run_id=run_id, expected_total_decimal=exp)
        self.metrics.record_wap_run(result)
        return result

    def inspect_snapshots(self) -> list[SnapshotInfo]:
        """List chronological Iceberg v2 snapshots and branch refs."""
        self._ensure_bootstrapped()
        return WapBranchGovernor(self.warehouse).inspect_snapshots()

    def rollback(self, target_snapshot_id: int) -> RollbackReport:
        """Perform < 1s time-travel rollback to a prior Iceberg v2 snapshot."""
        self._ensure_bootstrapped()
        return WapBranchGovernor(self.warehouse).rollback_to_snapshot(target_snapshot_id)

    def rescue_small_files(
        self,
        *,
        file_count: int = 500,
        retain_last_snapshots: int = 2,
    ) -> SmallFileCompactionResult:
        """Reproduce small-file explosion and execute bin-pack compaction + snapshot expiry."""
        sf_wh = LocalIcebergWarehouse(
            self.warehouse.warehouse_root / "_cli_sf", shield=self.shield
        )
        sf_wh.bootstrap()
        SmallFileCompactor.seed_small_files(sf_wh, file_count=file_count)
        res = SmallFileCompactor.compact_and_expire(
            sf_wh, retain_last_snapshots=retain_last_snapshots
        )
        self.metrics.record_compaction(res)
        return res

    def rescue_skew(
        self,
        *,
        seed: int = 42,
        fact_rows: int = 10_000,
        dim_rows: int = 200,
        salt_buckets: int = 16,
    ) -> SkewJoinRescueResult:
        """Benchmark 90% hot-key skewed join vs deterministic salting with exact DECIMAL parity."""
        fact, dim = generate_skew_datasets(seed=seed, fact_rows=fact_rows, dim_rows=dim_rows)
        return SkewedJoinSalter().run_benchmark(fact, dim, salt_buckets=salt_buckets)

    def run_evals(
        self,
        *,
        small_file_count: int = 50,
        skew_fact_rows: int = 2_000,
    ) -> CoreEvalSuiteResult:
        """Run offline $0 C.O.R.E. invariant eval suite across CDC, WAP, Rescue, and OTel."""
        self._ensure_bootstrapped()
        return SisEvalHarness(
            odcs_yaml=self.odcs_yaml, rescue_yaml=self.rescue_yaml
        ).run_all(
            self.warehouse,
            small_file_count=small_file_count,
            skew_fact_rows=skew_fact_rows,
        )

    def list_wap_manifests(self) -> list[dict[str, object]]:
        """List stored WAP audit manifests from ~/.sis-kit/manifests/."""
        gov = WapBranchGovernor(self.warehouse)
        if not gov.manifest_dir.exists():
            return []
        manifests: list[dict[str, object]] = []
        for path in sorted(gov.manifest_dir.glob("*.json")):
            parsed = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(parsed, dict):
                manifests.append({str(k): v for k, v in parsed.items()})
        return manifests

    def get_metrics(self) -> dict[str, object]:
        """Return low-cardinality OTLP JSON metrics payload."""
        return self.metrics.export_otlp_json()

    def get_metrics_prometheus(self) -> str:
        """Return Prometheus text exposition metrics."""
        return self.metrics.export_prometheus_text()
