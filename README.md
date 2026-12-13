# streaming-iceberg-spark-wap-rescue-kit

Open-Core Data Forward Deployed Engineering (FDE) engine for out-of-order **CDC Streaming** (`Redpanda`/`Kafka` -> `PySpark` -> **Apache Iceberg v2**), atomic **Write-Audit-Publish (`WAP`)** with snapshot branching and `< 1s` time-travel rollback, and reproducible **Cluster Rescue** benchmarks (`Small-File Compaction >= 10x`, `Skew Salting/AQE`, and `Optimistic Concurrency`) in strict `DECIMAL(18,4)`.

## Architecture

```mermaid
flowchart TD
    CDC["CDC Stream (Redpanda / seed=42)"] --> ING["CdcIcebergStreamIngestor<br/>Watermark + LSN + Tombstones + DECIMAL(18,4)"]
    ING --> BR["Iceberg v2 Branch<br/>wap_audit_&lt;run_id&gt;"]
    BR --> AUD{"WapAuditSuite<br/>ODCS v3.1 + Zero Dup + Exact Sum"}
    AUD -- "Fail" --> QUAR["Frozen Branch | main 100% Intact"]
    AUD -- "Pass" --> FF["Atomic fast_forward -> main + SHA-256 Manifest"]
    FF --> RES["SparkRescueBenchmarkSuite<br/>Compaction >= 10x | Skew Salting 16 Buckets"]
    RES --> IFACES["SDK | CLI sis | FastAPI 127.0.0.1:8120 | sis-mcp"]
```

## Quickstart (Offline `$0` CI Mode & Docker Distributed Stack)

```powershell
uv venv .venv --python 3.12
uv pip install --python .\.venv\Scripts\python.exe -e ".[dev]"
.\.venv\Scripts\pytest.exe --cov=sis_kit --cov-fail-under=90 -v
```

Start local `Redpanda + MinIO S3 + Iceberg REST Catalog`:

```bash
docker compose -f deploy/docker-compose.yml up -d
```

## 4-Interface Parity

1. **Python SDK (`StreamingIcebergRescueKit`):**
   ```python
   from sis_kit import StreamingIcebergRescueKit
   kit = StreamingIcebergRescueKit()
   report = kit.stream_cdc(seed=42, count=200)
   ```
2. **CLI (`sis`):**
   - `sis stream-cdc --seed 42 --count 200`
   - `sis wap-run --run-id batch01`
   - `sis inspect-snapshots`
   - `sis rollback --to-snapshot <snapshot_id>`
   - `sis rescue small-files --file-count 500`
   - `sis rescue skew --fact-rows 10000 --salt-buckets 16`
   - `sis eval`
3. **REST API (`FastAPI` default `127.0.0.1:8120`):** `/health`, `/api/v1/stream-cdc`, `/api/v1/wap-run`, `/api/v1/snapshots`, `/api/v1/rollback`, `/api/v1/rescue/small-files`, `/api/v1/rescue/skew`, `/api/v1/eval`, `/api/v1/metrics`.
4. **Read-Only MCP (`sis-mcp`):** `stdio` JSON-RPC 2.0 (`sis_inspect_snapshots`, `sis_list_wap_manifests`, `sis_get_metrics`) with `<untrusted_data>` (`OWASP LLM01`) containment.

## C.O.R.E. Governance & Stateless Shield

- **POP Coverage:** `POP_T_014` (CDC/DLQ), `POP_T_048` (Low-Cardinality OTel), `POP_T_074` (Quality/WAP), `POP_T_143` (Open Lakehouse), `POP_T_154` (`ClientPathShield`), `POP_T_181` (`ODCS v3.1`), `POP_B_180` (`DECIMAL(18,4)` FinOps).
- **Local State Isolation:** All local warehouses, DLQ logs, manifests, and fixtures are confined to `~/.sis-kit/` (never inside public repositories).
