# streaming-iceberg-spark-wap-rescue-kit

> **Open-Core Streaming & Lakehouse Reliability Engine:** Out-of-Order CDC Ingestion (`Redpanda`/`Kafka` -> `PySpark` -> **Apache Iceberg v2**), Atomic Write-Audit-Publish (`WAP`) Branching with `< 1s` Time-Travel Rollback, and Reproducible Spark Cluster Rescue Benchmarks in Strict `DECIMAL(18,4)` (`Python`, `PySpark`, `Apache Iceberg`, `Redpanda`, `FastAPI`, `MCP`).

---

## 1. Key Guarantees

- **Out-of-Order CDC Resilience:** Handles late-arriving watermarked events, Log Sequence Number (`LSN`) ordering, tombstones, and dead-letter quarantine while preserving strict `DECIMAL(18,4)` financial precision.
- **Atomic Write-Audit-Publish (`WAP`):** Stages batches on isolated Iceberg v2 audit branches (`wap_audit_<run_id>`); `main` stays `100%` untouched on `ODCS v3.1`, zero-duplicate, or sum-conservation failures, and merges atomically via `fast_forward` with a `SHA-256` manifest on pass.
- **Reproducible Cluster Rescue Benchmarks:** Demonstrates `>= 10x` small-file compaction reduction, 16-bucket skew salting / AQE optimization, and optimistic concurrency handling.
- **Dual Execution Mode (`$0` Offline CI + Docker Distributed Stack):** Runs deterministically offline at zero cost in Python CI or spins up a full local `Redpanda + MinIO S3 + Iceberg REST Catalog` topology via Docker Compose.

---

## 2. Architecture

```mermaid
flowchart TD
    CDC["CDC Stream (Redpanda / seed=42)"] --> ING["CdcIcebergStreamIngestor (Watermark + LSN + DECIMAL 18,4)"]
    ING --> BR["Iceberg v2 Audit Branch (wap_audit_run_id)"]
    BR --> AUD{"WapAuditSuite (ODCS v3.1 + Zero Dup + Exact Sum)"}
    AUD -- "Fail" --> QUAR["Frozen Audit Branch (main 100% Intact)"]
    AUD -- "Pass" --> FF["Atomic fast_forward -> main + SHA-256 Manifest"]
    FF --> RES["SparkRescueBenchmarkSuite (Compaction >= 10x | Skew Salting 16 Buckets)"]
    RES --> IFACES["SDK | CLI sis | FastAPI 127.0.0.1:8120 | sis-mcp"]
```

---

## 3. Quickstart & Verification Gates

```powershell
# Offline $0 CI & unit test suite (>= 90% coverage)
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"
.\.venv\Scripts\pytest.exe --cov=sis_kit --cov-fail-under=90 -v

# Optional: full local Redpanda + MinIO S3 + Iceberg REST Catalog
docker compose -f deploy/docker-compose.yml up -d
```

### 4-Interface Parity (`SDK == CLI == FastAPI == MCP`)

- **Python SDK (`StreamingIcebergRescueKit`):**
  ```python
  from sis_kit import StreamingIcebergRescueKit

  kit = StreamingIcebergRescueKit()
  report = kit.stream_cdc(seed=42, count=200)
  ```
- **CLI (`sis`):**
  ```bash
  sis stream-cdc --seed 42 --count 200
  sis wap-run --run-id batch01
  sis inspect-snapshots
  sis rollback --to-snapshot <snapshot_id>
  sis eval
  ```
- **FastAPI REST (`127.0.0.1:8120`):** `/health`, `/api/v1/stream-cdc`, `/api/v1/wap-run`, `/api/v1/snapshots`, `/api/v1/rollback`, `/api/v1/rescue/small-files`, `/api/v1/rescue/skew`, `/api/v1/eval`, `/api/v1/metrics`.
- **Read-Only MCP Server (`sis-mcp` stdio):** Exposes `sis_inspect_snapshots`, `sis_list_wap_manifests`, and `sis_get_metrics` wrapped inside `<untrusted_data>`.

---

## 4. Repository Map

| Path | Purpose |
| :--- | :--- |
| [`docs/`](docs/) | `ARCHITECTURE.md` and `ADR-001..005` (Iceberg WAP, CDC LSN/Watermarks, `DECIMAL(18,4)` + ODCS, Dual Engine, Cluster Rescue) |
| [`catalog/`](catalog/) | Declarative `iceberg_odcs_contracts.yaml` and `rescue_benchmarks.yaml` |
| [`deploy/`](deploy/) | `docker-compose.yml` for local Redpanda, MinIO S3, and Iceberg REST Catalog |
| [`src/sis_kit/`](src/sis_kit/) | CDC ingestor, WAP auditor, cluster rescue benchmarks, SDK, CLI, FastAPI, and `sis-mcp` |
| [`scripts/`](scripts/) & [`tests/`](tests/) | Environment bootstrap, synthetic CDC/skew generator, and `>= 90%` coverage unit/integration tests |

---

## 5. Stateless Design & Security

- Zero proprietary client schemas, credentials, or external clusters exist in Git; local Iceberg warehouses, DLQ logs, manifests, and fixtures stay isolated inside `~/.sis-kit/`.
- Strict schema contracts and `WAP` snapshot isolation prevent partial or corrupt writes from ever reaching downstream consumers.
