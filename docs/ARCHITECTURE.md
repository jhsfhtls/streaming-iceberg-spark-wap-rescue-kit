# Architecture Overview — `streaming-iceberg-spark-wap-rescue-kit`

Open-Core Data Forward Deployed Engineering (FDE) reference architecture combining:
1. **Out-of-Order Streaming CDC (`Redpanda` / deterministic `seed=42`)** -> watermark filtering, `(source_ts_ms, lsn)` ordering, tombstone protection, and ACID `MERGE INTO` on **Apache Iceberg v2**.
2. **Atomic Write-Audit-Publish (`WAP`)** -> isolated branch writes (`wap_audit_<run_id>`), `ODCS v3.1` + `DECIMAL(18,4)` gates, zero-copy `fast_forward("main", branch)`, and `< 1s` time-travel rollback.
3. **Cluster Rescue Benchmark Suite** -> reproducible Before/After proofs for Small-File Compaction (`>= 10x` file reduction), Skewed Join Salting (`16` buckets + AQE), and Optimistic Concurrency retry.

```mermaid
flowchart LR
    SRC["CDC Stream (seed=42 / Redpanda)"] --> ING["CdcIcebergStreamIngestor<br/>Watermark + LSN + Tombstones"]
    ING --> BR["Iceberg v2 Branch<br/>wap_audit_&lt;run_id&gt;"]
    BR --> AUD{"ODCS v3.1 & DECIMAL(18,4)<br/>WAP Audit Gate"}
    AUD -- "Pass" --> MAIN["Atomic fast_forward to main"]
    AUD -- "Fail" --> QUAR["Frozen Branch + Intact main"]
    MAIN --> RES["Cluster Rescue Suite<br/>Compaction >= 10x | Skew Salting"]
```

## Architecture Decision Records

- [ADR-001: Iceberg v2 & Write-Audit-Publish Branching](adr/ADR-001-iceberg-v2-wap-branching.md)
- [ADR-002: Out-of-Order CDC Watermark, LSN Ordering & Tombstones](adr/ADR-002-cdc-lsn-watermark-tombstones.md)
- [ADR-003: Strict DECIMAL(18,4) Zero-Float & ODCS v3.1 Contracts](adr/ADR-003-decimal-18-4-and-odcs-v3-1.md)
- [ADR-004: Dual-Mode Offline CI FileIO vs PySpark Distributed Stack](adr/ADR-004-offline-ci-fileio-dual-engine.md)
- [ADR-005: Cluster Rescue Benchmarks & ClientPathShield](adr/ADR-005-cluster-rescue-and-client-path-shield.md)
