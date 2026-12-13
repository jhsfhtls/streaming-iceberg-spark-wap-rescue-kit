"""CLI generator for deterministic CDC out-of-order and 90%-skew datasets (seed=42)."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

import pyarrow.parquet as pq

from sis_kit.generators import generate_cdc_events, generate_skew_datasets
from sis_kit.shield.client_path_shield import ClientPathShield


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate deterministic seed=42 fixtures.")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--cdc-count", type=int, default=200)
    parser.add_argument("--fact-rows", type=int, default=100_000)
    parser.add_argument("--output-dir", type=Path, default=None)
    args = parser.parse_args()

    shield = ClientPathShield()
    out_dir = shield.validate_output_path(
        args.output_dir or (shield.state_root / "fixtures"),
        allow_operations_client=False,
    )
    out_dir.mkdir(parents=True, exist_ok=True)

    cdc_path = out_dir / f"cdc_events_seed{args.seed}.jsonl"
    events = generate_cdc_events(seed=args.seed, count=args.cdc_count)
    cdc_lines = "\n".join(json.dumps(ev, separators=(",", ":")) for ev in events) + "\n"
    cdc_path.write_bytes(cdc_lines.encode("utf-8"))

    fact_table, dim_table = generate_skew_datasets(seed=args.seed, fact_rows=args.fact_rows)
    fact_path = out_dir / f"skew_fact_seed{args.seed}.parquet"
    dim_path = out_dir / f"skew_dim_seed{args.seed}.parquet"
    pq.write_table(fact_table, fact_path, compression="zstd")
    pq.write_table(dim_table, dim_path, compression="zstd")

    for item in (cdc_path, fact_path, dim_path):
        print(f"{item.name}: sha256={_sha256(item)} path={item}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
