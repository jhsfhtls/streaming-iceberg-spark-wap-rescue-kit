"""WapBranchGovernor: isolated Iceberg v2 branch writes, fast_forward promotion, and rollback."""

from __future__ import annotations

import hashlib
import json
import re
import time
from collections.abc import Mapping, Sequence
from decimal import Decimal
from pathlib import Path

import pyarrow as pa

from sis_kit.cdc.ingestor import ACTIVE_ARROW_SCHEMA
from sis_kit.shield.decimal_guard import parse_decimal_18_4, reject_nested_floats
from sis_kit.wap.audit import WapAuditSuite
from sis_kit.wap.models import RollbackReport, SnapshotInfo, WapRunResult
from sis_kit.warehouse import LEDGER_EVENTS_TABLE, LocalIcebergWarehouse

_RUN_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


class SparkWapSqlPlanner:
    """Generates Spark SQL DDL/procedures for Iceberg v2 WAP branching and time-travel."""

    @staticmethod
    def build_create_branch_sql(table_id: str, branch_name: str) -> str:
        """Return Spark SQL statement to create an isolated Iceberg audit branch."""
        return f"ALTER TABLE {table_id} CREATE BRANCH {branch_name}"

    @staticmethod
    def build_fast_forward_sql(
        table_id: str,
        branch_name: str,
        *,
        catalog_name: str = "sis_cat",
    ) -> str:
        """Return Iceberg Spark procedure call to atomically fast-forward main."""
        return (
            f"CALL {catalog_name}.system.fast_forward("
            f"table => '{table_id}', branch => 'main', to => '{branch_name}')"
        )

    @staticmethod
    def build_rollback_sql(
        table_id: str,
        snapshot_id: int,
        *,
        catalog_name: str = "sis_cat",
    ) -> str:
        """Return Iceberg Spark procedure call to roll back to a prior snapshot."""
        return (
            f"CALL {catalog_name}.system.rollback_to_snapshot("
            f"table => '{table_id}', snapshot_id => {snapshot_id})"
        )


class WapBranchGovernor:
    """Orchestrates atomic Write-Audit-Publish (WAP) branching and < 1s time-travel rollback."""

    def __init__(
        self,
        warehouse: LocalIcebergWarehouse,
        *,
        audit_suite: WapAuditSuite | None = None,
        manifest_dir: Path | None = None,
    ) -> None:
        self.warehouse = warehouse
        self.audit_suite = audit_suite or WapAuditSuite()
        target_dir = manifest_dir or (warehouse.shield.state_root / "manifests")
        self.manifest_dir = warehouse.shield.validate_output_path(
            target_dir, allow_operations_client=False
        )

    @staticmethod
    def _to_staged_arrow(raw_rows: Sequence[Mapping[str, object]]) -> pa.Table:
        staged: list[dict[str, object]] = []
        for raw in raw_rows:
            payload = {str(k): v for k, v in raw.items()}
            reject_nested_floats(payload)
            raw_pk = payload.get("entity_pk")
            staged.append(
                {
                    "entity_pk": "" if raw_pk is None else str(raw_pk),
                    "event_id": str(payload.get("event_id", "")),
                    "op": str(payload.get("op", "c")),
                    "source_ts_ms": int(str(payload.get("source_ts_ms", 0))),
                    "lsn": int(str(payload.get("lsn", 0))),
                    "amount_decimal": parse_decimal_18_4(payload.get("amount_decimal", "0")),
                    "partition_key": str(payload.get("partition_key", "1970-01-01")),
                }
            )
        return pa.Table.from_pylist(staged, schema=ACTIVE_ARROW_SCHEMA)

    def _write_manifest(self, payload: dict[str, object], filename: str) -> tuple[Path, str]:
        self.manifest_dir.mkdir(parents=True, exist_ok=True)
        path = self.warehouse.shield.validate_output_path(
            self.manifest_dir / filename,
            allow_operations_client=False,
        )
        encoded = (json.dumps(payload, indent=2, sort_keys=True) + "\n").encode("utf-8")
        path.write_bytes(encoded)
        return path, hashlib.sha256(encoded).hexdigest()

    def run_wap_batch(
        self,
        raw_rows: Sequence[Mapping[str, object]],
        *,
        run_id: str,
        table_id: str = LEDGER_EVENTS_TABLE,
        expected_total_decimal: Decimal | None = None,
    ) -> WapRunResult:
        """Write batch to an isolated branch, audit it, and fast-forward main iff green."""
        if not _RUN_ID_PATTERN.match(run_id):
            raise ValueError(f"Invalid run_id '{run_id}'; expected alphanumeric, '-', or '_'.")
        branch_name = f"wap_audit_{run_id}"

        catalog = self.warehouse.get_catalog()
        table = catalog.load_table(table_id)
        if branch_name in table.refs():
            raise ValueError(f"Audit branch '{branch_name}' already exists; use a new run_id.")

        main_before = table.current_snapshot()
        baseline_row_count: int | None = None
        if main_before is None:
            # Iceberg requires at least one committed snapshot before creating non-main branches.
            empty_tbl = pa.Table.from_pylist([], schema=ACTIVE_ARROW_SCHEMA)
            table.append(empty_tbl)
            table = catalog.load_table(table_id)
            main_before = table.current_snapshot()
            baseline_row_count = 0
        else:
            baseline_row_count = table.scan(snapshot_id=main_before.snapshot_id).to_arrow().num_rows

        assert main_before is not None
        main_id_before = int(main_before.snapshot_id)

        table.manage_snapshots().create_branch(main_id_before, branch_name).commit()
        table = catalog.load_table(table_id)

        staged_arrow = self._to_staged_arrow(raw_rows)
        table.overwrite(staged_arrow, branch=branch_name)

        table = catalog.load_table(table_id)
        branch_snap = table.snapshot_by_name(branch_name)
        if branch_snap is None:
            raise RuntimeError(f"Branch '{branch_name}' snapshot missing after write.")
        branch_snap_id = int(branch_snap.snapshot_id)

        staged_rows = table.scan(snapshot_id=branch_snap_id).to_arrow().to_pylist()
        audit_report = self.audit_suite.evaluate(
            staged_rows,
            branch_name=branch_name,
            snapshot_id=branch_snap_id,
            baseline_row_count=baseline_row_count,
            expected_total_decimal=expected_total_decimal,
        )

        promoted = audit_report.passed
        if promoted:
            table.manage_snapshots().set_current_snapshot(snapshot_id=branch_snap_id).commit()
            table = catalog.load_table(table_id)

        main_after = table.current_snapshot()
        main_id_after = int(main_after.snapshot_id) if main_after is not None else None

        status_tag = "promoted" if promoted else "frozen"
        manifest_payload: dict[str, object] = {
            "run_id": run_id,
            "table_id": table_id,
            "branch_name": branch_name,
            "promoted": promoted,
            "branch_snapshot_id": branch_snap_id,
            "main_snapshot_id_before": main_id_before,
            "main_snapshot_id_after": main_id_after,
            "row_count": audit_report.row_count,
            "total_decimal": str(audit_report.total_decimal),
            "checks": [c.model_dump(mode="json") for c in audit_report.checks],
        }
        manifest_path, manifest_sha256 = self._write_manifest(
            manifest_payload,
            f"{branch_name}_{status_tag}.json",
        )

        return WapRunResult(
            run_id=run_id,
            branch_name=branch_name,
            promoted=promoted,
            branch_snapshot_id=branch_snap_id,
            main_snapshot_id_before=main_id_before,
            main_snapshot_id_after=main_id_after,
            manifest_path=str(manifest_path),
            manifest_sha256=manifest_sha256,
            audit=audit_report,
        )

    def inspect_snapshots(self, table_id: str = LEDGER_EVENTS_TABLE) -> list[SnapshotInfo]:
        """List Iceberg v2 snapshots chronologically with current main and branch refs."""
        table = self.warehouse.get_catalog().load_table(table_id)
        current = table.current_snapshot()
        current_id = int(current.snapshot_id) if current is not None else None

        refs_by_snap: dict[int, list[str]] = {}
        for ref_name, ref in table.refs().items():
            refs_by_snap.setdefault(int(ref.snapshot_id), []).append(ref_name)

        infos: list[SnapshotInfo] = []
        for snap in sorted(table.snapshots(), key=lambda s: int(s.timestamp_ms)):
            sid = int(snap.snapshot_id)
            op = snap.summary.operation.value if snap.summary is not None else "unknown"
            infos.append(
                SnapshotInfo(
                    snapshot_id=sid,
                    parent_snapshot_id=(
                        int(snap.parent_snapshot_id)
                        if snap.parent_snapshot_id is not None
                        else None
                    ),
                    timestamp_ms=int(snap.timestamp_ms),
                    operation=op,
                    is_current_main=(sid == current_id),
                    branches=tuple(sorted(refs_by_snap.get(sid, []))),
                )
            )
        return infos

    def rollback_to_snapshot(
        self,
        target_snapshot_id: int,
        *,
        table_id: str = LEDGER_EVENTS_TABLE,
    ) -> RollbackReport:
        """Restore main pointer to a prior healthy snapshot without rewriting Parquet files."""
        catalog = self.warehouse.get_catalog()
        table = catalog.load_table(table_id)
        if table.snapshot_by_id(target_snapshot_id) is None:
            raise ValueError(f"Snapshot {target_snapshot_id} does not exist in {table_id}.")

        prev = table.current_snapshot()
        prev_id = int(prev.snapshot_id) if prev is not None else None

        start_ns = time.perf_counter_ns()
        table.manage_snapshots().set_current_snapshot(snapshot_id=target_snapshot_id).commit()
        elapsed_ms = parse_decimal_18_4(
            Decimal(time.perf_counter_ns() - start_ns) / Decimal("1000000")
        )

        refreshed = catalog.load_table(table_id)
        rows = refreshed.scan().to_arrow().to_pylist()
        total_dec = sum(
            (parse_decimal_18_4(r["amount_decimal"]) for r in rows),
            Decimal("0.0000"),
        )
        return RollbackReport(
            previous_snapshot_id=prev_id,
            target_snapshot_id=target_snapshot_id,
            elapsed_ms=elapsed_ms,
            active_row_count=len(rows),
            active_total_decimal=total_dec,
        )
