"""Unit tests for AI/BI Genie curation artifacts and benchmark runner."""

from __future__ import annotations

import json
import unittest
from pathlib import Path

from genie.run_benchmarks import load_benchmarks, main as run_benchmarks_main

REPO_ROOT = Path(__file__).resolve().parent.parent


class TestGenieBenchmarks(unittest.TestCase):
    def test_load_benchmarks_contract(self) -> None:
        benchmarks = load_benchmarks(REPO_ROOT / "genie" / "benchmark_questions.json")
        self.assertEqual(len(benchmarks), 12)
        categories = {b["category"] for b in benchmarks}
        self.assertEqual(categories, {"simple", "medium", "complex"})
        for b in benchmarks:
            self.assertIn("workspace.llm_finops_gold.", b["expected_sql"])

    def test_genie_space_json_sorted_and_valid(self) -> None:
        with (REPO_ROOT / "genie" / "genie_space.json").open(encoding="utf-8") as fh:
            space = json.load(fh)
        self.assertEqual(space["version"], 2)
        tables = space["data_sources"]["tables"]
        identifiers = [t["identifier"] for t in tables]
        self.assertEqual(identifiers, sorted(identifiers))
        for table in tables:
            cols = [c["column_name"] for c in table.get("column_configs", [])]
            self.assertEqual(cols, sorted(cols))

    def test_runner_dry_run_exits_zero(self) -> None:
        rc = run_benchmarks_main(
            ["--benchmarks-file", str(REPO_ROOT / "genie" / "benchmark_questions.json"), "--dry-run"]
        )
        self.assertEqual(rc, 0)


if __name__ == "__main__":
    unittest.main()
