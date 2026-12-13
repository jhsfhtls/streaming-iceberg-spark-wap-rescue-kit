"""ODCS v3.1 and DECIMAL(18,4) WAP audit suite (POP_T_074 / POP_T_181 / POP_B_180)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from decimal import Decimal
from pathlib import Path

import yaml

from sis_kit.shield.decimal_guard import (
    DecimalPrecisionError,
    FloatForbiddenError,
    parse_decimal_18_4,
    reject_nested_floats,
)
from sis_kit.wap.models import AuditCheckResult, WapAuditPolicy, WapAuditReport


class WapAuditSuite:
    """Evaluates staged Iceberg branch data against ODCS v3.1 & DECIMAL(18,4) gates."""

    def __init__(self, policy: WapAuditPolicy | None = None) -> None:
        self.policy = policy or WapAuditPolicy()

    @classmethod
    def from_odcs_yaml(cls, yaml_path: Path) -> WapAuditSuite:
        """Load WAP audit thresholds from an ODCS v3.1 contract YAML file."""
        raw = yaml.safe_load(yaml_path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError(f"Expected mapping in ODCS contract YAML: {yaml_path}")
        reject_nested_floats(raw)
        wap_cfg = raw.get("wapAuditPolicy", {})
        if not isinstance(wap_cfg, dict):
            raise ValueError("wapAuditPolicy section must be a mapping.")
        policy = WapAuditPolicy(
            decimal_tolerance=parse_decimal_18_4(wap_cfg.get("decimalTolerance", "0.0000")),
            max_null_primary_keys=int(wap_cfg.get("maxNullPrimaryKeys", 0)),
            max_duplicate_primary_keys=int(wap_cfg.get("maxDuplicatePrimaryKeys", 0)),
            max_volume_drift_ratio=(
                parse_decimal_18_4(wap_cfg["maxVolumeDriftRatio"])
                if wap_cfg.get("maxVolumeDriftRatio") is not None
                else None
            ),
        )
        return cls(policy=policy)

    def evaluate(
        self,
        rows: Sequence[Mapping[str, object]],
        *,
        branch_name: str,
        snapshot_id: int,
        baseline_row_count: int | None = None,
        expected_total_decimal: Decimal | None = None,
    ) -> WapAuditReport:
        """Run all deterministic WAP quality and accounting checks on staged branch rows."""
        checks: list[AuditCheckResult] = []
        row_count = len(rows)

        # 1. Minimum row count
        min_ok = row_count >= self.policy.min_row_count
        checks.append(
            AuditCheckResult(
                check_name="min_row_count",
                passed=min_ok,
                detail=f"row_count={row_count} (min={self.policy.min_row_count})",
            )
        )

        # 2. Null / blank primary keys
        null_pks = sum(
            1
            for r in rows
            if r.get("entity_pk") is None or not str(r.get("entity_pk", "")).strip()
        )
        null_ok = null_pks <= self.policy.max_null_primary_keys
        checks.append(
            AuditCheckResult(
                check_name="null_primary_keys",
                passed=null_ok,
                detail=f"null_or_blank_pks={null_pks} (max={self.policy.max_null_primary_keys})",
            )
        )

        # 3. Duplicate primary keys
        non_empty_pks = [
            str(r["entity_pk"]).strip()
            for r in rows
            if r.get("entity_pk") is not None and str(r.get("entity_pk")).strip()
        ]
        dup_pks = len(non_empty_pks) - len(set(non_empty_pks))
        dup_ok = dup_pks <= self.policy.max_duplicate_primary_keys
        checks.append(
            AuditCheckResult(
                check_name="duplicate_primary_keys",
                passed=dup_ok,
                detail=f"duplicate_pks={dup_pks} (max={self.policy.max_duplicate_primary_keys})",
            )
        )

        # 4. DECIMAL(18,4) integrity, non-negative guard, and exact reconciliation
        total_decimal = Decimal("0.0000")
        decimal_errors: list[str] = []
        negative_count = 0
        for idx, row in enumerate(rows):
            try:
                amt = parse_decimal_18_4(row.get("amount_decimal"))
            except (FloatForbiddenError, DecimalPrecisionError) as exc:
                decimal_errors.append(f"row[{idx}]: {exc}")
                continue
            if not self.policy.allow_negative_amounts and amt < Decimal("0.0000"):
                negative_count += 1
            total_decimal += amt

        reconcile_ok = True
        reconcile_msg = f"total_decimal={total_decimal}"
        if expected_total_decimal is not None:
            expected_q = parse_decimal_18_4(expected_total_decimal)
            diff = abs(total_decimal - expected_q)
            reconcile_ok = diff <= self.policy.decimal_tolerance
            reconcile_msg += (
                f", expected={expected_q}, diff={diff}, tol={self.policy.decimal_tolerance}"
            )

        dec_ok = not decimal_errors and negative_count == 0 and reconcile_ok
        checks.append(
            AuditCheckResult(
                check_name="decimal_integrity_and_reconciliation",
                passed=dec_ok,
                detail=(
                    f"{reconcile_msg}, negative_count={negative_count}, "
                    f"parse_errors={len(decimal_errors)}"
                ),
            )
        )

        # 5. Volume drift check (only when a non-zero baseline exists)
        if (
            baseline_row_count is not None
            and baseline_row_count > 0
            and self.policy.max_volume_drift_ratio is not None
        ):
            drift = abs(Decimal(row_count - baseline_row_count)) / Decimal(baseline_row_count)
            drift_ok = drift <= self.policy.max_volume_drift_ratio
            drift_detail = (
                f"baseline={baseline_row_count}, current={row_count}, "
                f"drift={drift:.4f}, max={self.policy.max_volume_drift_ratio}"
            )
        else:
            drift_ok = True
            drift_detail = f"baseline={baseline_row_count}, current={row_count} (skipped)"

        checks.append(
            AuditCheckResult(
                check_name="volume_drift",
                passed=drift_ok,
                detail=drift_detail,
            )
        )

        passed = all(c.passed for c in checks)
        return WapAuditReport(
            branch_name=branch_name,
            snapshot_id=snapshot_id,
            passed=passed,
            row_count=row_count,
            total_decimal=total_decimal,
            checks=tuple(checks),
        )
