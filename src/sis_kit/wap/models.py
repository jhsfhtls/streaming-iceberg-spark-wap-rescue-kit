"""Pydantic v2 models for Write-Audit-Publish (WAP) policies, audits, and rollbacks."""

from __future__ import annotations

from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from sis_kit.shield.decimal_guard import parse_decimal_18_4


class WapAuditPolicy(BaseModel):
    """ODCS v3.1-aligned quality and financial reconciliation thresholds for WAP."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    decimal_tolerance: Decimal = Decimal("0.0000")
    max_null_primary_keys: int = Field(default=0, ge=0)
    max_duplicate_primary_keys: int = Field(default=0, ge=0)
    max_volume_drift_ratio: Decimal | None = Decimal("0.2500")
    allow_negative_amounts: bool = False
    min_row_count: int = Field(default=1, ge=0)

    @field_validator("decimal_tolerance", "max_volume_drift_ratio", mode="before")
    @classmethod
    def _validate_decimal_fields(cls, value: object) -> Decimal | None:
        if value is None:
            return None
        return parse_decimal_18_4(value)


class AuditCheckResult(BaseModel):
    """Single deterministic WAP audit assertion outcome."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    check_name: str
    passed: bool
    detail: str


class WapAuditReport(BaseModel):
    """Aggregate WAP audit gate verdict for an isolated Iceberg branch snapshot."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    branch_name: str
    snapshot_id: int
    passed: bool
    row_count: int
    total_decimal: Decimal
    checks: tuple[AuditCheckResult, ...]


class WapRunResult(BaseModel):
    """Atomic WAP execution result including promotion status and SHA-256 manifest."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    run_id: str
    branch_name: str
    promoted: bool
    branch_snapshot_id: int
    main_snapshot_id_before: int | None
    main_snapshot_id_after: int | None
    manifest_path: str
    manifest_sha256: str
    audit: WapAuditReport


class SnapshotInfo(BaseModel):
    """Metadata view of an Apache Iceberg v2 snapshot and its branch/tag refs."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    snapshot_id: int
    parent_snapshot_id: int | None
    timestamp_ms: int
    operation: str
    is_current_main: bool
    branches: tuple[str, ...]


class RollbackReport(BaseModel):
    """Result of sub-second time-travel rollback to a prior Iceberg v2 snapshot."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    previous_snapshot_id: int | None
    target_snapshot_id: int
    elapsed_ms: Decimal
    active_row_count: int
    active_total_decimal: Decimal
