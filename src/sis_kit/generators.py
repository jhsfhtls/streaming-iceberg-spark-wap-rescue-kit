"""Deterministic synthetic CDC out-of-order and 90%-skew dataset generators (seed=42)."""

from __future__ import annotations

import random
from decimal import Decimal

import pyarrow as pa

from sis_kit.shield.decimal_guard import parse_decimal_18_4

BASE_TS_MS = 1_735_000_000_000


def _format_cents_as_decimal_str(cents: int) -> str:
    sign = "-" if cents < 0 else ""
    abs_cents = abs(cents)
    whole, frac = divmod(abs_cents, 100)
    return f"{sign}{whole}.{frac:02d}00"


def generate_cdc_events(seed: int = 42, count: int = 200) -> list[dict[str, object]]:
    """Generate deterministic Debezium-style CDC envelopes with adversarial edge cases."""
    if count < 12:
        raise ValueError("count must be at least 12 to include all adversarial CDC patterns.")

    rng = random.Random(seed)
    events: list[dict[str, object]] = []
    lsn_counter = 1000

    # Reserve first 6 events to guarantee deterministic adversarial edge cases:
    # 1) Entity ENT-0001: newer UPDATE followed by stale out-of-order UPDATE.
    # 2) Entity ENT-0002: DELETE tombstone followed by stale late UPDATE (must not resurrect).
    # 3) Entity ENT-0003: exact duplicate event_id delivery.
    canned: list[dict[str, object]] = [
        {
            "event_id": "evt-0001-create",
            "op": "c",
            "entity_pk": "ENT-0001",
            "source_ts_ms": BASE_TS_MS + 1000,
            "lsn": 101,
            "amount_decimal": "150.0000",
            "partition_key": "2026-12-13",
        },
        {
            "event_id": "evt-0001-upd-new",
            "op": "u",
            "entity_pk": "ENT-0001",
            "source_ts_ms": BASE_TS_MS + 3000,
            "lsn": 103,
            "amount_decimal": "275.5000",
            "partition_key": "2026-12-13",
        },
        {
            "event_id": "evt-0001-upd-stale",
            "op": "u",
            "entity_pk": "ENT-0001",
            "source_ts_ms": BASE_TS_MS + 2000,
            "lsn": 102,
            "amount_decimal": "199.9900",
            "partition_key": "2026-12-13",
        },
        {
            "event_id": "evt-0002-create",
            "op": "c",
            "entity_pk": "ENT-0002",
            "source_ts_ms": BASE_TS_MS + 1000,
            "lsn": 201,
            "amount_decimal": "500.0000",
            "partition_key": "2026-12-13",
        },
        {
            "event_id": "evt-0002-delete",
            "op": "d",
            "entity_pk": "ENT-0002",
            "source_ts_ms": BASE_TS_MS + 4000,
            "lsn": 203,
            "amount_decimal": "0.0000",
            "partition_key": "2026-12-13",
        },
        {
            "event_id": "evt-0002-late-resurrect",
            "op": "u",
            "entity_pk": "ENT-0002",
            "source_ts_ms": BASE_TS_MS + 2500,
            "lsn": 202,
            "amount_decimal": "999.0000",
            "partition_key": "2026-12-13",
        },
        {
            "event_id": "evt-0003-dup",
            "op": "c",
            "entity_pk": "ENT-0003",
            "source_ts_ms": BASE_TS_MS + 1500,
            "lsn": 301,
            "amount_decimal": "42.2500",
            "partition_key": "2026-12-13",
        },
        {
            "event_id": "evt-0003-dup",
            "op": "c",
            "entity_pk": "ENT-0003",
            "source_ts_ms": BASE_TS_MS + 1500,
            "lsn": 301,
            "amount_decimal": "42.2500",
            "partition_key": "2026-12-13",
        },
    ]
    events.extend(canned)

    remaining = count - len(events)
    for idx in range(remaining):
        lsn_counter += 1
        entity_idx = rng.randint(4, max(10, count // 3))
        op = rng.choices(["c", "u", "d", "r"], weights=[35, 45, 10, 10], k=1)[0]
        ts_offset = rng.randint(1000, 120_000)
        cents = 0 if op == "d" else rng.randint(100, 500_000)
        amount_str = str(parse_decimal_18_4(_format_cents_as_decimal_str(cents)))
        events.append(
            {
                "event_id": f"evt-syn-{seed}-{idx:05d}",
                "op": op,
                "entity_pk": f"ENT-{entity_idx:04d}",
                "source_ts_ms": BASE_TS_MS + ts_offset,
                "lsn": lsn_counter,
                "amount_decimal": amount_str,
                "partition_key": "2026-12-13",
            }
        )
    return events


def generate_skew_datasets(
    seed: int = 42,
    fact_rows: int = 100_000,
    dim_rows: int = 1_000,
    hot_key: str = "CUST-WHALE-0001",
    hot_key_ratio: Decimal = Decimal("0.9000"),
) -> tuple[pa.Table, pa.Table]:
    """Generate deterministic fact and dimension Arrow tables with exact DECIMAL(18,4) amounts."""
    if fact_rows <= 0 or dim_rows <= 1:
        raise ValueError("fact_rows must be > 0 and dim_rows must be > 1.")
    if hot_key_ratio <= Decimal("0") or hot_key_ratio >= Decimal("1"):
        raise ValueError("hot_key_ratio must be strictly between 0 and 1.")

    rng = random.Random(seed)
    hot_count = int(Decimal(fact_rows) * hot_key_ratio)
    cold_count = fact_rows - hot_count

    dim_keys = [hot_key] + [f"CUST-REG-{i:04d}" for i in range(1, dim_rows)]
    dim_tiers = ["WHALE"] + [rng.choice(["GOLD", "SILVER", "BRONZE"]) for _ in range(1, dim_rows)]
    dim_mults = [Decimal("1.0000")] + [
        parse_decimal_18_4(f"1.{rng.randint(0, 25):02d}00") for _ in range(1, dim_rows)
    ]
    dim_table = pa.table(
        {
            "customer_key": pa.array(dim_keys, type=pa.string()),
            "tier": pa.array(dim_tiers, type=pa.string()),
            "fee_multiplier": pa.array(dim_mults, type=pa.decimal128(18, 4)),
        }
    )

    cold_keys_pool = dim_keys[1:]
    fact_keys = [hot_key] * hot_count + [rng.choice(cold_keys_pool) for _ in range(cold_count)]
    rng.shuffle(fact_keys)

    # Generate exact integer-scaled Decimal(18,4) amounts (zero float).
    fact_amounts = [
        Decimal(rng.randint(1000, 250000)) / Decimal("100") for _ in range(fact_rows)
    ]
    fact_ids = [f"TX-{i:07d}" for i in range(fact_rows)]
    fact_table = pa.table(
        {
            "tx_id": pa.array(fact_ids, type=pa.string()),
            "customer_key": pa.array(fact_keys, type=pa.string()),
            "amount_decimal": pa.array(fact_amounts, type=pa.decimal128(18, 4)),
        }
    )
    return fact_table, dim_table
