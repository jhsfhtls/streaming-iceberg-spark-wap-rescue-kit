# ADR-005: Cluster Rescue Benchmarks & ClientPathShield (`POP_T_154`)

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
Field Data FDE rescues repeatedly diagnose small-file explosions, 90% join key skew, and optimistic commit conflicts, while needing strict isolation between public Open-Core code and client artifacts.

## Decision
1. `catalog/rescue_benchmarks.yaml` fixes deterministic parameters (`seed=42`, `>= 500` small files -> `>= 10x` reduction, `100,000` skewed rows with `90%` hot key and `16` salt buckets).
2. `ClientPathShield` confines local warehouses, checkpoints, DLQ, and fixtures to `~/.sis-kit/` and permits client deliverables only inside `../operations/Clientes/<Cliente>/`, blocking writes inside public repositories (`core`, `streaming-iceberg-spark-wap-rescue-kit`).

## Consequences
- Zero IP leakage (`POP_T_154`) and reproducible Before/After FinOps scorecards.
