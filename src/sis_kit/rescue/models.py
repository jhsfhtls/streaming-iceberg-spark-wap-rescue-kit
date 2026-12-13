"""Strict Pydantic v2 models for Cluster Rescue benchmarks and FinOps scorecards."""

from __future__ import annotations

from decimal import Decimal

from pydantic import BaseModel, ConfigDict


class SmallFileCompactionResult(BaseModel):
    """Before/After evidence for Iceberg v2 bin-pack compaction and snapshot expiration."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    files_before: int
    files_after: int
    reduction_ratio: Decimal
    snapshots_before: int
    snapshots_after: int
    snapshots_expired: int
    scan_ms_before: Decimal
    scan_ms_after: Decimal
    rows_before: int
    rows_after: int
    sum_decimal_before: Decimal
    sum_decimal_after: Decimal
    parity_ok: bool


class SkewJoinRescueResult(BaseModel):
    """Before/After evidence for deterministic key salting + AQE on 90% skewed joins."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    fact_rows: int
    dim_rows: int
    salt_buckets: int
    max_partition_rows_before: int
    median_partition_rows_before: int
    skew_ratio_before: Decimal
    max_partition_rows_after: int
    median_partition_rows_after: int
    skew_ratio_after: Decimal
    joined_rows_before: int
    joined_rows_after: int
    baseline_total_decimal: Decimal
    salted_total_decimal: Decimal
    parity_ok: bool


class OptimisticConflictResult(BaseModel):
    """Concurrency convergence report for parallel Iceberg v2 writers."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    workers: int
    max_retries: int
    total_commits_succeeded: int
    conflict_retries: int
    final_row_count: int
    final_total_decimal: Decimal
    metadata_intact: bool


class FinOpsRescueScorecard(BaseModel):
    """Unified Cluster Rescue FinOps scorecard across all 3 Data FDE scenarios."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    seed: int
    small_files: SmallFileCompactionResult
    skew_join: SkewJoinRescueResult
    optimistic_concurrency: OptimisticConflictResult
    estimated_s3_list_get_savings_pct: Decimal
    estimated_compute_skew_savings_pct: Decimal
    all_gates_passed: bool
