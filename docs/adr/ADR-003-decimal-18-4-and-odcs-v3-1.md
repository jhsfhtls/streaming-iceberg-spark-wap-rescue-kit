# ADR-003: Strict DECIMAL(18,4) Zero-Float & ODCS v3.1 Contracts

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
IEEE 754 binary `float` introduces rounding drift in financial ledgers and breaks exact Before/After parity checks across compaction and skewed join rescues (`POP_B_180`).

## Decision
1. All monetary values use Python `decimal.Decimal` quantized to `0.0001` (`ROUND_HALF_EVEN`) and stored as Arrow/Iceberg `DECIMAL(18,4)`.
2. Runtime guards (`parse_decimal_18_4`, `reject_nested_floats`) reject `float` and `bool` inputs explicitly with typed exceptions.
3. Table schemas and WAP thresholds are declared in `catalog/iceberg_odcs_contracts.yaml` (`ODCS v3.1`, `decimalTolerance: "0.0000"`).

## Consequences
- Bit-exact reconciliation before and after compaction, skew salting, and WAP promotion.
