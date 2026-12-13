"""Deterministic Key Salting + AQE skewed join benchmark and Spark Rescue SQL planner."""

from __future__ import annotations

import hashlib
import statistics
from decimal import Decimal

import pyarrow as pa

from sis_kit.rescue.models import SkewJoinRescueResult
from sis_kit.shield.decimal_guard import parse_decimal_18_4


class SparkRescueSqlPlanner:
    """Generates PySpark + Iceberg v2 maintenance SQL and AQE skew rescue configs."""

    @staticmethod
    def build_binpack_compaction_sql(
        table_id: str,
        *,
        target_file_size_bytes: int = 16_777_216,
        catalog_name: str = "sis_cat",
    ) -> str:
        """Return Iceberg Spark rewrite_data_files bin-pack compaction SQL."""
        return (
            f"CALL {catalog_name}.system.rewrite_data_files("
            f"table => '{table_id}', strategy => 'binpack', "
            f"options => map('target-file-size-bytes', '{target_file_size_bytes}'))"
        )

    @staticmethod
    def build_expire_snapshots_sql(
        table_id: str,
        *,
        retain_last: int = 2,
        catalog_name: str = "sis_cat",
    ) -> str:
        """Return Iceberg Spark expire_snapshots SQL."""
        return (
            f"CALL {catalog_name}.system.expire_snapshots("
            f"table => '{table_id}', retain_last => {retain_last})"
        )

    @staticmethod
    def build_aqe_skew_spark_config(*, shuffle_partitions: int = 16) -> dict[str, str]:
        """Return Spark AQE configuration mitigating shuffle skew and spill."""
        return {
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.skewJoin.enabled": "true",
            "spark.sql.adaptive.coalescePartitions.enabled": "true",
            "spark.sql.shuffle.partitions": str(shuffle_partitions),
        }


class SkewedJoinSalter:
    """Benchmarks baseline skewed join vs deterministic key salting with exact DECIMAL(18,4)."""

    @staticmethod
    def _hash_bucket(key: str, num_partitions: int) -> int:
        digest = hashlib.blake2b(key.encode("utf-8"), digest_size=8).digest()
        return int.from_bytes(digest, "big") % num_partitions

    def run_benchmark(
        self,
        fact_table: pa.Table,
        dim_table: pa.Table,
        *,
        salt_buckets: int = 16,
        num_partitions: int = 16,
        max_skew_ratio_after: Decimal = Decimal("2.5000"),
    ) -> SkewJoinRescueResult:
        """Execute baseline vs salted join proving skew reduction and exact DECIMAL(18,4) parity."""
        if salt_buckets <= 1 or num_partitions <= 1:
            raise ValueError("salt_buckets and num_partitions must be > 1.")

        dim_lookup: dict[str, Decimal] = {}
        dim_keys = dim_table["customer_key"].to_pylist()
        dim_mults = dim_table["fee_multiplier"].to_pylist()
        for ck, mult in zip(dim_keys, dim_mults, strict=True):
            dim_lookup[str(ck)] = parse_decimal_18_4(mult)

        # Build salted dimension view (key#salt -> fee_multiplier) for exact join parity.
        salted_dim: dict[str, Decimal] = {
            f"{ck}#{salt}": mult
            for ck, mult in dim_lookup.items()
            for salt in range(salt_buckets)
        }

        fact_keys = fact_table["customer_key"].to_pylist()
        fact_amounts = fact_table["amount_decimal"].to_pylist()

        before_counts = [0] * num_partitions
        after_counts = [0] * num_partitions
        joined_before = 0
        joined_after = 0
        baseline_total = Decimal("0.0000")
        salted_total = Decimal("0.0000")

        for idx, (raw_key, raw_amt) in enumerate(zip(fact_keys, fact_amounts, strict=True)):
            ck = str(raw_key)
            amt = parse_decimal_18_4(raw_amt)
            base_part = self._hash_bucket(ck, num_partitions)

            mult_before = dim_lookup.get(ck)
            if mult_before is not None:
                before_counts[base_part] += 1
                joined_before += 1
                baseline_total += parse_decimal_18_4(amt * mult_before)

            salt = idx % salt_buckets
            salted_key = f"{ck}#{salt}"
            mult_after = salted_dim.get(salted_key)
            if mult_after is not None:
                salted_part = (base_part + salt) % num_partitions
                after_counts[salted_part] += 1
                joined_after += 1
                salted_total += parse_decimal_18_4(amt * mult_after)

        max_before = max(before_counts)
        med_before = max(1, int(statistics.median(before_counts)))
        skew_before = parse_decimal_18_4(Decimal(max_before) / Decimal(med_before))

        max_after = max(after_counts)
        med_after = max(1, int(statistics.median(after_counts)))
        skew_after = parse_decimal_18_4(Decimal(max_after) / Decimal(med_after))

        max_allowed = parse_decimal_18_4(max_skew_ratio_after)
        parity_ok = (
            joined_before == joined_after
            and baseline_total == salted_total
            and skew_after <= max_allowed
            and skew_after < skew_before
        )
        return SkewJoinRescueResult(
            fact_rows=fact_table.num_rows,
            dim_rows=dim_table.num_rows,
            salt_buckets=salt_buckets,
            max_partition_rows_before=max_before,
            median_partition_rows_before=med_before,
            skew_ratio_before=skew_before,
            max_partition_rows_after=max_after,
            median_partition_rows_after=med_after,
            skew_ratio_after=skew_after,
            joined_rows_before=joined_before,
            joined_rows_after=joined_after,
            baseline_total_decimal=baseline_total,
            salted_total_decimal=salted_total,
            parity_ok=parity_ok,
        )
