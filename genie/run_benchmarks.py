"""CLI runner to validate and execute AI/BI Genie benchmark SQLs against Databricks Gold tables."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

REQUIRED_BENCHMARK_FIELDS = ("id", "question_pt", "category", "expected_sql", "key_assertions")


def load_benchmarks(path: Path) -> list[dict[str, Any]]:
    """Load and validate benchmark definitions from JSON."""
    with path.open(encoding="utf-8") as fh:
        data = json.load(fh)

    if not isinstance(data, list) or not data:
        raise ValueError(f"Expected a non-empty list of benchmarks in {path}")

    seen_ids: set[str] = set()
    for idx, item in enumerate(data):
        if not isinstance(item, dict):
            raise ValueError(f"Benchmark at index {idx} must be an object")
        for field in REQUIRED_BENCHMARK_FIELDS:
            if field not in item or not item[field]:
                raise ValueError(f"Benchmark at index {idx} is missing required field '{field}'")
        bid = str(item["id"])
        if bid in seen_ids:
            raise ValueError(f"Duplicate benchmark id '{bid}'")
        seen_ids.add(bid)

    return data


def run_against_warehouse(
    benchmarks: list[dict[str, Any]],
    warehouse_id: str,
    profile: str,
) -> list[dict[str, Any]]:
    """Execute all expected benchmark SQL queries in a single batch via Databricks CLI."""
    sql_args = [b["expected_sql"] for b in benchmarks]
    cmd = [
        "databricks",
        "experimental",
        "aitools",
        "tools",
        "query",
        "--warehouse",
        warehouse_id,
        "--output",
        "json",
        "--profile",
        profile,
        *sql_args,
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"Databricks CLI query failed (rc={proc.returncode}): {proc.stderr.strip()}")
    return json.loads(proc.stdout)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Validate and run AI/BI Genie benchmark SQLs against workspace.llm_finops_gold."
    )
    parser.add_argument(
        "--benchmarks-file",
        type=Path,
        default=Path("genie/benchmark_questions.json"),
        help="Path to benchmark_questions.json",
    )
    parser.add_argument(
        "--warehouse-id",
        default="f11a1cd5d28bb67d",
        help="Databricks Serverless SQL Warehouse ID",
    )
    parser.add_argument(
        "--profile",
        default="DEFAULT",
        help="Databricks CLI config profile",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Only validate the benchmark JSON structure without executing SQL on Databricks",
    )
    args = parser.parse_args(argv)

    benchmarks = load_benchmarks(args.benchmarks_file)
    print(f"Loaded and validated {len(benchmarks)} benchmarks from {args.benchmarks_file}.")

    if args.dry_run:
        for b in benchmarks:
            print(f"  [DRY-RUN] {b['id']} ({b['category']}): {b['question_pt']}")
        return 0

    results = run_against_warehouse(benchmarks, args.warehouse_id, args.profile)
    passed = 0
    for b, res in zip(benchmarks, results):
        state = res.get("state", "UNKNOWN")
        row_count = len(res.get("rows", []))
        elapsed = res.get("elapsed_ms", 0)
        ok = state == "SUCCEEDED" and row_count > 0
        if ok:
            passed += 1
        marker = "PASS" if ok else "FAIL"
        print(f"  [{marker}] {b['id']} ({b['category']}) | state={state} | rows={row_count} | {elapsed}ms")

    print(f"\nSummary: {passed}/{len(benchmarks)} benchmarks passed.")
    return 0 if passed == len(benchmarks) else 1


if __name__ == "__main__":
    sys.exit(main())
