# ADR-001: Apache Iceberg v2 & Write-Audit-Publish (WAP) Branching

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
Direct streaming writes into production `main` expose broken batches, null primary keys, or financial drift to downstream BI/CFO consumers before SRE triage can react.

## Decision
1. All target tables use **Apache Iceberg format-version 2** (`format-version=2`) with row-level deletes and snapshot lineage.
2. Every ingestion batch writes to an isolated audit branch (`wap_audit_<run_id>`), invisible to default `main` readers.
3. Promotion occurs exclusively via atomic zero-copy `fast_forward("main", branch)` after all `ODCS v3.1` and `DECIMAL(18,4)` audit gates pass; failures freeze the branch for forensics while keeping `main` 100% intact.
4. Rollback uses metadata pointer restoration (`< 1s`) without rewriting Parquet data files.

## Consequences
- Zero partial or corrupted writes visible on `main`.
- Requires periodic snapshot expiration (`expire_snapshots`) during Cluster Rescue maintenance.
