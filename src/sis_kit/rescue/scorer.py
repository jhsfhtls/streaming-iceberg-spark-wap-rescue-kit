"""FinOps rescue scorer and reproducible benchmark suite orchestrator."""

from __future__ import annotations

import json
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

import yaml

from sis_kit.generators import generate_skew_datasets
from sis_kit.rescue.concurrency import OptimisticConflictTester
from sis_kit.rescue.models import (
    FinOpsRescueScorecard,
    OptimisticConflictResult,
    SkewJoinRescueResult,
    SmallFileCompactionResult,
)
from sis_kit.rescue.skew_salting import SkewedJoinSalter
from sis_kit.rescue.small_files import SmallFileCompactor
from sis_kit.shield.client_path_shield import ClientPathShield
from sis_kit.shield.decimal_guard import parse_decimal_18_4, reject_nested_floats
from sis_kit.warehouse import LocalIcebergWarehouse


class FinOpsScorer:
    """Computes deterministic FinOps Before/After efficiency gains in DECIMAL(18,4)."""

    @staticmethod
    def score(
        *,
        seed: int,
        small_files: SmallFileCompactionResult,
        skew_join: SkewJoinRescueResult,
        optimistic_concurrency: OptimisticConflictResult,
    ) -> FinOpsRescueScorecard:
        """Aggregate individual rescue metrics into a unified FinOps scorecard."""
        s3_savings = parse_decimal_18_4(
            (
                Decimal("1")
                - Decimal(small_files.files_after) / Decimal(max(1, small_files.files_before))
            )
            * Decimal("100")
        )
        skew_savings = parse_decimal_18_4(
            (
                Decimal("1")
                - skew_join.skew_ratio_after
                / max(Decimal("1.0000"), skew_join.skew_ratio_before)
            )
            * Decimal("100")
        )
        all_passed = (
            small_files.parity_ok
            and skew_join.parity_ok
            and optimistic_concurrency.metadata_intact
        )
        return FinOpsRescueScorecard(
            seed=seed,
            small_files=small_files,
            skew_join=skew_join,
            optimistic_concurrency=optimistic_concurrency,
            estimated_s3_list_get_savings_pct=s3_savings,
            estimated_compute_skew_savings_pct=skew_savings,
            all_gates_passed=all_passed,
        )


@dataclass(frozen=True)
class RescueBenchmarkConfig:
    """Loaded parameters from catalog/rescue_benchmarks.yaml."""

    seed: int
    initial_file_count: int
    min_reduction_ratio: Decimal
    retain_last_snapshots: int
    fact_rows: int
    dim_rows: int
    hot_key: str
    hot_key_ratio: Decimal
    salt_buckets: int
    max_skew_ratio_after: Decimal
    workers: int
    max_retries: int
    backoff_base_ms: int


class RescueBenchmarkSuite:
    """Runs all 3 Cluster Rescue benchmarks and exports a zero-float FinOps scorecard."""

    def __init__(self, config: RescueBenchmarkConfig) -> None:
        self.config = config

    @classmethod
    def from_yaml(cls, yaml_path: Path) -> RescueBenchmarkSuite:
        """Parse rescue benchmark parameters from YAML without binary floats."""
        raw = yaml.safe_load(yaml_path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError(f"Expected mapping in {yaml_path}")
        reject_nested_floats(raw)
        sf = raw["small_files"]
        sk = raw["skew_join"]
        oc = raw["optimistic_concurrency"]
        cfg = RescueBenchmarkConfig(
            seed=int(raw.get("seed", 42)),
            initial_file_count=int(sf["initial_file_count"]),
            min_reduction_ratio=parse_decimal_18_4(sf["min_reduction_ratio"]),
            retain_last_snapshots=int(sf["expire_snapshots_retain_last"]),
            fact_rows=int(sk["fact_rows"]),
            dim_rows=int(sk["dim_rows"]),
            hot_key=str(sk["hot_key"]),
            hot_key_ratio=parse_decimal_18_4(sk["hot_key_ratio"]),
            salt_buckets=int(sk["salt_buckets"]),
            max_skew_ratio_after=parse_decimal_18_4(
                sk.get("max_skew_ratio_after_rescue", sk.get("max_skew_ratio_after", "2.50"))
            ),
            workers=int(oc["workers"]),
            max_retries=int(oc["max_retries"]),
            backoff_base_ms=int(oc["backoff_base_ms"]),
        )
        return cls(config=cfg)

    def run_all(
        self,
        warehouse: LocalIcebergWarehouse,
        *,
        fact_rows_override: int | None = None,
        small_file_count_override: int | None = None,
    ) -> FinOpsRescueScorecard:
        """Execute Small-Files, Skew Salting, and Optimistic Concurrency rescues."""
        sf_wh = LocalIcebergWarehouse(
            warehouse.warehouse_root / "_rescue_small_files", shield=warehouse.shield
        )
        sf_wh.bootstrap()
        sf_count = small_file_count_override or self.config.initial_file_count
        SmallFileCompactor.seed_small_files(sf_wh, file_count=sf_count)
        sf_res = SmallFileCompactor.compact_and_expire(
            sf_wh,
            retain_last_snapshots=self.config.retain_last_snapshots,
            min_reduction_ratio=self.config.min_reduction_ratio,
        )

        fact_tbl, dim_tbl = generate_skew_datasets(
            seed=self.config.seed,
            fact_rows=fact_rows_override or self.config.fact_rows,
            dim_rows=self.config.dim_rows,
            hot_key=self.config.hot_key,
            hot_key_ratio=self.config.hot_key_ratio,
        )
        skew_res = SkewedJoinSalter().run_benchmark(
            fact_tbl,
            dim_tbl,
            salt_buckets=self.config.salt_buckets,
            max_skew_ratio_after=self.config.max_skew_ratio_after,
        )

        conc_wh = LocalIcebergWarehouse(
            warehouse.warehouse_root / "_rescue_concurrency", shield=warehouse.shield
        )
        conc_wh.bootstrap()
        conc_res = OptimisticConflictTester.run_concurrent_appends(
            conc_wh,
            workers=self.config.workers,
            max_retries=self.config.max_retries,
            backoff_base_ms=self.config.backoff_base_ms,
        )

        return FinOpsScorer.score(
            seed=self.config.seed,
            small_files=sf_res,
            skew_join=skew_res,
            optimistic_concurrency=conc_res,
        )

    @staticmethod
    def export_scorecard(
        scorecard: FinOpsRescueScorecard,
        output_path: Path,
        *,
        shield: ClientPathShield,
    ) -> Path:
        """Export FinOps scorecard as UTF-8 LF JSON with string decimals (zero float)."""
        validated = shield.validate_output_path(output_path)
        validated.parent.mkdir(parents=True, exist_ok=True)
        payload = scorecard.model_dump(mode="json")
        reject_nested_floats(payload)
        encoded = (json.dumps(payload, indent=2, sort_keys=True) + "\n").encode("utf-8")
        validated.write_bytes(encoded)
        return validated
