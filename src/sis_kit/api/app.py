"""FastAPI /api/v1/* endpoints bound by default to 127.0.0.1:8120."""

from __future__ import annotations

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, ConfigDict, StrictInt, StrictStr

from sis_kit.sdk import StreamingIcebergRescueKit
from sis_kit.shield import (
    ClientPathShieldError,
    DecimalPrecisionError,
    FloatForbiddenError,
    reject_nested_floats,
)

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8120


class StreamCdcRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    seed: StrictInt = 42
    count: StrictInt = 200
    events: list[dict[str, object]] | None = None


class WapRunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    run_id: StrictStr
    rows: list[dict[str, object]]
    expected_total_decimal: StrictStr | None = None


class RollbackRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    target_snapshot_id: StrictInt


class RescueSmallFilesRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    file_count: StrictInt = 500
    retain_last_snapshots: StrictInt = 2


class RescueSkewRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    seed: StrictInt = 42
    fact_rows: StrictInt = 10_000
    dim_rows: StrictInt = 200
    salt_buckets: StrictInt = 16


class EvalRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    small_file_count: StrictInt = 50
    skew_fact_rows: StrictInt = 2_000


def create_app(kit: StreamingIcebergRescueKit | None = None) -> FastAPI:
    """Create FastAPI app delegating to StreamingIcebergRescueKit."""
    facade = kit or StreamingIcebergRescueKit()
    api = FastAPI(title="streaming-iceberg-spark-wap-rescue-kit", version="0.1.0")

    def _map_error(exc: Exception) -> HTTPException:
        if isinstance(exc, ClientPathShieldError):
            return HTTPException(status_code=403, detail=str(exc))
        return HTTPException(status_code=422, detail=str(exc))

    @api.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok", "version": "0.1.0"}

    @api.post("/api/v1/stream-cdc")
    def api_stream_cdc(req: StreamCdcRequest) -> dict[str, object]:
        try:
            if req.events is not None:
                reject_nested_floats(req.events)
            res = facade.stream_cdc(req.events, seed=req.seed, count=req.count)
            return res.model_dump(mode="json")
        except (ClientPathShieldError, FloatForbiddenError, DecimalPrecisionError, ValueError) as e:
            raise _map_error(e) from e

    @api.post("/api/v1/wap-run")
    def api_wap_run(req: WapRunRequest) -> dict[str, object]:
        try:
            reject_nested_floats(req.rows)
            res = facade.wap_run(
                req.rows,
                run_id=req.run_id,
                expected_total_decimal=req.expected_total_decimal,
            )
            return res.model_dump(mode="json")
        except (ClientPathShieldError, FloatForbiddenError, DecimalPrecisionError, ValueError) as e:
            raise _map_error(e) from e

    @api.get("/api/v1/snapshots")
    def api_snapshots() -> list[dict[str, object]]:
        try:
            return [s.model_dump(mode="json") for s in facade.inspect_snapshots()]
        except (ClientPathShieldError, ValueError) as e:
            raise _map_error(e) from e

    @api.post("/api/v1/rollback")
    def api_rollback(req: RollbackRequest) -> dict[str, object]:
        try:
            return facade.rollback(req.target_snapshot_id).model_dump(mode="json")
        except (ClientPathShieldError, ValueError) as e:
            raise _map_error(e) from e

    @api.post("/api/v1/rescue/small-files")
    def api_rescue_small_files(req: RescueSmallFilesRequest) -> dict[str, object]:
        try:
            res = facade.rescue_small_files(
                file_count=req.file_count, retain_last_snapshots=req.retain_last_snapshots
            )
            return res.model_dump(mode="json")
        except (ClientPathShieldError, ValueError) as e:
            raise _map_error(e) from e

    @api.post("/api/v1/rescue/skew")
    def api_rescue_skew(req: RescueSkewRequest) -> dict[str, object]:
        try:
            res = facade.rescue_skew(
                seed=req.seed,
                fact_rows=req.fact_rows,
                dim_rows=req.dim_rows,
                salt_buckets=req.salt_buckets,
            )
            return res.model_dump(mode="json")
        except (ClientPathShieldError, ValueError) as e:
            raise _map_error(e) from e

    @api.post("/api/v1/eval")
    def api_eval(req: EvalRequest) -> dict[str, object]:
        try:
            res = facade.run_evals(
                small_file_count=req.small_file_count, skew_fact_rows=req.skew_fact_rows
            )
            return res.model_dump(mode="json")
        except (ClientPathShieldError, ValueError) as e:
            raise _map_error(e) from e

    @api.get("/api/v1/metrics")
    def api_metrics() -> dict[str, object]:
        return facade.get_metrics()

    return api
