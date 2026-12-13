"""Typer CLI (`sis`) delegating all commands to StreamingIcebergRescueKit."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Annotated

import typer

from sis_kit.cdc.adapters import DeterministicCdcSource
from sis_kit.sdk import StreamingIcebergRescueKit
from sis_kit.shield import ClientPathShieldError, DecimalPrecisionError, FloatForbiddenError

app = typer.Typer(name="sis", no_args_is_help=True, help="Streaming Iceberg WAP & Rescue CLI.")
rescue_app = typer.Typer(no_args_is_help=True, help="Cluster Rescue benchmarks.")
app.add_typer(rescue_app, name="rescue")

WarehouseOpt = Annotated[Path | None, typer.Option("--warehouse")]


def _emit_json(payload: object) -> None:
    typer.echo(json.dumps(payload, indent=2, sort_keys=True))


def _make_kit(warehouse: Path | None) -> StreamingIcebergRescueKit:
    return StreamingIcebergRescueKit(warehouse_root=warehouse)


def _fail(exc: Exception) -> typer.Exit:
    typer.echo(f"Error: {exc}", err=True)
    return typer.Exit(code=2)


@app.command("stream-cdc")
def stream_cdc(
    seed: Annotated[int, typer.Option("--seed")] = 42,
    count: Annotated[int, typer.Option("--count")] = 200,
    warehouse: WarehouseOpt = None,
) -> None:
    """Ingest synthetic CDC stream into Iceberg v2 with watermark & tombstone guards."""
    try:
        report = _make_kit(warehouse).stream_cdc(seed=seed, count=count)
        _emit_json(report.model_dump(mode="json"))
    except (ClientPathShieldError, FloatForbiddenError, DecimalPrecisionError, ValueError) as exc:
        raise _fail(exc) from exc


@app.command("wap-run")
def wap_run(
    run_id: Annotated[str, typer.Option("--run-id")],
    input_jsonl: Annotated[Path | None, typer.Option("--input-jsonl")] = None,
    expected_total: Annotated[str | None, typer.Option("--expected-total")] = None,
    warehouse: WarehouseOpt = None,
) -> None:
    """Stage batch in an isolated WAP branch, audit ODCS v3.1 gates, and fast-forward iff green."""
    try:
        rows = (
            DeterministicCdcSource.read_jsonl(input_jsonl)
            if input_jsonl is not None
            else DeterministicCdcSource(seed=42, count=12).read_batch()[:4]
        )
        res = _make_kit(warehouse).wap_run(
            rows, run_id=run_id, expected_total_decimal=expected_total
        )
        _emit_json(res.model_dump(mode="json"))
    except (ClientPathShieldError, FloatForbiddenError, DecimalPrecisionError, ValueError) as exc:
        raise _fail(exc) from exc


@app.command("inspect-snapshots")
def inspect_snapshots(
    warehouse: WarehouseOpt = None,
) -> None:
    """List Iceberg v2 snapshots and branch refs."""
    try:
        snaps = _make_kit(warehouse).inspect_snapshots()
        _emit_json([s.model_dump(mode="json") for s in snaps])
    except (ClientPathShieldError, ValueError) as exc:
        raise _fail(exc) from exc


@app.command("rollback")
def rollback(
    to_snapshot: Annotated[int, typer.Option("--to-snapshot")],
    warehouse: WarehouseOpt = None,
) -> None:
    """Restore main branch pointer to a previous healthy Iceberg v2 snapshot."""
    try:
        res = _make_kit(warehouse).rollback(to_snapshot)
        _emit_json(res.model_dump(mode="json"))
    except (ClientPathShieldError, ValueError) as exc:
        raise _fail(exc) from exc


@rescue_app.command("small-files")
def rescue_small_files(
    file_count: Annotated[int, typer.Option("--file-count")] = 500,
    retain_last: Annotated[int, typer.Option("--retain-last")] = 2,
    warehouse: WarehouseOpt = None,
) -> None:
    """Run small-file compaction (>= 10x reduction) and snapshot expiration benchmark."""
    try:
        res = _make_kit(warehouse).rescue_small_files(
            file_count=file_count, retain_last_snapshots=retain_last
        )
        _emit_json(res.model_dump(mode="json"))
    except (ClientPathShieldError, ValueError) as exc:
        raise _fail(exc) from exc


@rescue_app.command("skew")
def rescue_skew(
    seed: Annotated[int, typer.Option("--seed")] = 42,
    fact_rows: Annotated[int, typer.Option("--fact-rows")] = 10_000,
    salt_buckets: Annotated[int, typer.Option("--salt-buckets")] = 16,
    warehouse: WarehouseOpt = None,
) -> None:
    """Run 90% hot-key skewed join vs deterministic salting benchmark."""
    try:
        res = _make_kit(warehouse).rescue_skew(
            seed=seed, fact_rows=fact_rows, salt_buckets=salt_buckets
        )
        _emit_json(res.model_dump(mode="json"))
    except (ClientPathShieldError, ValueError) as exc:
        raise _fail(exc) from exc


@app.command("eval")
def run_eval(
    small_file_count: Annotated[int, typer.Option("--small-file-count")] = 50,
    skew_fact_rows: Annotated[int, typer.Option("--skew-fact-rows")] = 2_000,
    warehouse: WarehouseOpt = None,
) -> None:
    """Run deterministic $0 C.O.R.E. invariant eval suite."""
    try:
        res = _make_kit(warehouse).run_evals(
            small_file_count=small_file_count, skew_fact_rows=skew_fact_rows
        )
        _emit_json(res.model_dump(mode="json"))
    except (ClientPathShieldError, ValueError) as exc:
        raise _fail(exc) from exc
