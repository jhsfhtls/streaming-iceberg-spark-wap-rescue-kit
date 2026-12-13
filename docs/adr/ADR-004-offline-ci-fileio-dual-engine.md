# ADR-004: Dual-Mode Offline CI FileIO vs PySpark Distributed Stack

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
Unit and adversarial CI suites must run deterministically at `$0` cost without cloud buckets, internet access, or heavy container startup, while production FDE engagements use PySpark + Redpanda + MinIO + Iceberg REST.

## Decision
1. **Offline CI Mode:** `PyIceberg` `SqlCatalog` + `PyArrowFileIO` over local Iceberg v2 warehouses (`~/.sis-kit/` or pytest `tmp_path`) for zero-network, deterministic `$0` verification.
2. **Distributed Mode:** `deploy/docker-compose.yml` provisions `Redpanda`, `MinIO S3`, and `Iceberg REST`, paired with PySpark SQL (`MERGE INTO`, `rewrite_data_files`, `AQE` + key salting) validated under dedicated markers.

## Consequences
- Sub-second offline feedback loop in CI plus full distributed parity locally via Docker Compose.
