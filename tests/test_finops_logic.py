"""Unit tests for FinOps utilities and synthetic data batch generator."""

from __future__ import annotations

import csv
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from data_generator.finops_utils import (
    LLM_REQUESTS_BASE_FIELDS,
    LLM_REQUESTS_EVOLVED_FIELDS,
    LOOKBACK_DAYS,
    MODELS_COLUMNS,
    REFERENCE_END_TIMESTAMP,
    TEAMS_COLUMNS,
    VALID_ENVIRONMENTS,
    VALID_FEEDBACK,
    VALID_STATUSES,
    calculate_cost_usd,
)
from data_generator.generate_batch import generate_batch


def _read_ndjson(path: Path) -> list[dict]:
    with path.open("r", encoding="utf-8") as fh:
        return [json.loads(line) for line in fh if line.strip()]


class TestCalculateCostUsd(unittest.TestCase):
    def test_standard_cost_without_cached_tokens(self) -> None:
        # 1M input @ $3.00 + 500k output @ $15.00 = $3.00 + $7.50 = $10.50
        cost = calculate_cost_usd(
            input_tokens=1_000_000,
            output_tokens=500_000,
            input_cost_per_1m=3.0,
            output_cost_per_1m=15.0,
        )
        self.assertAlmostEqual(cost, 10.50, places=9)

    def test_cached_tokens_receive_fifty_percent_discount(self) -> None:
        # 1M input (400k cached @ 50%, 600k uncached @ 100%) @ $2.00/1M = $1.60
        # + 250k output @ $8.00/1M = $2.00 -> total $3.60
        cost = calculate_cost_usd(
            input_tokens=1_000_000,
            output_tokens=250_000,
            input_cost_per_1m=2.0,
            output_cost_per_1m=8.0,
            cached_tokens=400_000,
        )
        self.assertAlmostEqual(cost, 3.60, places=9)

    def test_cached_tokens_clamped_to_input_tokens(self) -> None:
        # Even if cached_tokens > input_tokens, discount applies only up to input_tokens.
        cost = calculate_cost_usd(
            input_tokens=1_000_000,
            output_tokens=0,
            input_cost_per_1m=4.0,
            output_cost_per_1m=10.0,
            cached_tokens=2_500_000,
        )
        self.assertAlmostEqual(cost, 2.00, places=9)

    def test_negative_and_none_values_clamped_to_non_negative(self) -> None:
        self.assertEqual(calculate_cost_usd(-100, -50, 3.0, 15.0, cached_tokens=-10), 0.0)
        self.assertEqual(calculate_cost_usd(None, None, 3.0, 15.0, cached_tokens=None), 0.0)
        self.assertEqual(calculate_cost_usd(1000, 1000, -1.0, -2.0), 0.0)


class TestBatchGenerator(unittest.TestCase):
    def test_batch_1_outputs_and_schema(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp)
            generate_batch(1, out_dir, seed=42)

            models_path = out_dir / "models" / "models.csv"
            teams_path = out_dir / "teams" / "teams.csv"
            requests_path = out_dir / "llm_requests" / "llm_requests_batch_01.json"

            self.assertTrue(models_path.is_file())
            self.assertTrue(teams_path.is_file())
            self.assertTrue(requests_path.is_file())

            with models_path.open("r", encoding="utf-8", newline="") as fh:
                reader = csv.DictReader(fh)
                self.assertEqual(tuple(reader.fieldnames or ()), MODELS_COLUMNS)
                models = list(reader)
            self.assertEqual(len(models), 6)
            self.assertEqual(
                {m["model_id"] for m in models},
                {
                    "gemini-2.5-pro",
                    "gemini-2.5-flash",
                    "gpt-4.1",
                    "gpt-4.1-mini",
                    "claude-3.7-sonnet",
                    "claude-3.5-haiku",
                },
            )
            self.assertEqual({m["provider"] for m in models}, {"Google", "OpenAI", "Anthropic"})

            with teams_path.open("r", encoding="utf-8", newline="") as fh:
                reader = csv.DictReader(fh)
                self.assertEqual(tuple(reader.fieldnames or ()), TEAMS_COLUMNS)
                teams = list(reader)
            self.assertEqual(len(teams), 5)
            self.assertEqual(
                {t["team_id"] for t in teams},
                {"team_support", "team_eng", "team_marketing", "team_risk", "team_data"},
            )

            events = _read_ndjson(requests_path)
            self.assertEqual(len(events), 2000)

            model_ids = {m["model_id"] for m in models}
            team_ids = {t["team_id"] for t in teams}
            min_ts = REFERENCE_END_TIMESTAMP - timedelta(days=LOOKBACK_DAYS)

            status_counts = {"success": 0, "error": 0, "timeout": 0}
            for idx, event in enumerate(events, start=1):
                self.assertEqual(tuple(event.keys()), LLM_REQUESTS_BASE_FIELDS)
                self.assertEqual(event["request_id"], f"req_b1_{idx:05d}")
                ts = datetime.strptime(event["request_timestamp"], "%Y-%m-%dT%H:%M:%SZ").replace(
                    tzinfo=timezone.utc
                )
                self.assertGreaterEqual(ts, min_ts)
                self.assertLessEqual(ts, REFERENCE_END_TIMESTAMP)
                self.assertIn(event["team_id"], team_ids)
                self.assertIn(event["model_id"], model_ids)
                self.assertIn(event["environment"], VALID_ENVIRONMENTS)
                self.assertIn(event["status"], VALID_STATUSES)
                self.assertIn(event["user_feedback"], VALID_FEEDBACK)
                self.assertIsInstance(event["input_tokens"], int)
                self.assertGreater(event["input_tokens"], 0)
                self.assertIsInstance(event["output_tokens"], int)
                self.assertGreaterEqual(event["output_tokens"], 0)
                if event["status"] in ("error", "timeout"):
                    self.assertEqual(event["output_tokens"], 0)
                self.assertIsInstance(event["latency_ms"], int)
                self.assertGreater(event["latency_ms"], 0)
                status_counts[event["status"]] += 1

            # Verify realistic status proportions around ~92% / ~5% / ~3%.
            self.assertGreater(status_counts["success"], 1750)
            self.assertGreater(status_counts["error"], 50)
            self.assertGreater(status_counts["timeout"], 25)

    def test_batch_2_increment_duplicates_and_dirty_records(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp)
            generate_batch(1, out_dir, seed=42)
            generate_batch(2, out_dir, seed=42)

            b1_events = _read_ndjson(out_dir / "llm_requests" / "llm_requests_batch_01.json")
            b2_events = _read_ndjson(out_dir / "llm_requests" / "llm_requests_batch_02.json")

            self.assertEqual(len(b2_events), 355)

            valid_b2 = [e for e in b2_events if e["request_id"].startswith("req_b2_0")]
            dup_b2 = [e for e in b2_events if e["request_id"].startswith("req_b1_")]
            dirty_b2 = [e for e in b2_events if e["request_id"].startswith("req_b2_dirty_")]

            self.assertEqual(len(valid_b2), 300)
            self.assertEqual([e["request_id"] for e in valid_b2], [f"req_b2_{i:05d}" for i in range(1, 301)])

            self.assertEqual(len(dup_b2), 25)
            self.assertEqual(dup_b2, b1_events[:25])

            self.assertEqual(len(dirty_b2), 30)
            neg_latency = [e for e in dirty_b2 if e["latency_ms"] == -150]
            null_input = [e for e in dirty_b2 if e["input_tokens"] is None]
            unknown_model_neg_out = [
                e
                for e in dirty_b2
                if e["model_id"] == "unknown-model-99" and e["output_tokens"] == -50
            ]
            self.assertEqual(len(neg_latency), 10)
            self.assertEqual(len(null_input), 10)
            self.assertEqual(len(unknown_model_neg_out), 10)

    def test_batch_3_schema_evolution_and_malformed_records(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp)
            generate_batch(3, out_dir, seed=42)

            b3_events = _read_ndjson(out_dir / "llm_requests" / "llm_requests_batch_03.json")
            self.assertEqual(len(b3_events), 310)

            valid_b3 = [e for e in b3_events if e["request_id"].startswith("req_b3_0")]
            malformed_b3 = [e for e in b3_events if e["request_id"].startswith("req_b3_malformed_")]

            self.assertEqual(len(valid_b3), 300)
            for idx, event in enumerate(valid_b3, start=1):
                self.assertEqual(tuple(event.keys()), LLM_REQUESTS_EVOLVED_FIELDS)
                self.assertEqual(event["request_id"], f"req_b3_{idx:05d}")
                self.assertIsInstance(event["cached_tokens"], int)
                self.assertGreaterEqual(event["cached_tokens"], 0)
                self.assertLessEqual(event["cached_tokens"], event["input_tokens"])
                self.assertIsInstance(event["reasoning_tokens"], int)
                self.assertGreaterEqual(event["reasoning_tokens"], 0)

            self.assertEqual(len(malformed_b3), 10)
            corrupted_fields = [
                e
                for e in malformed_b3
                if isinstance(e["input_tokens"], str) or isinstance(e["latency_ms"], str)
            ]
            self.assertEqual(len(corrupted_fields), 10)

    def test_cli_determinism(self) -> None:
        with tempfile.TemporaryDirectory() as tmp1, tempfile.TemporaryDirectory() as tmp2:
            for out_dir in (tmp1, tmp2):
                result = subprocess.run(
                    [
                        sys.executable,
                        str(PROJECT_ROOT / "data_generator" / "generate_batch.py"),
                        "--batch",
                        "1",
                        "--output-dir",
                        out_dir,
                        "--seed",
                        "42",
                    ],
                    capture_output=True,
                    text=True,
                    check=True,
                )
                self.assertIn("llm_requests_batch_01.json", result.stdout)

            for rel_path in (
                Path("models") / "models.csv",
                Path("teams") / "teams.csv",
                Path("llm_requests") / "llm_requests_batch_01.json",
            ):
                self.assertEqual(
                    (Path(tmp1) / rel_path).read_text(encoding="utf-8"),
                    (Path(tmp2) / rel_path).read_text(encoding="utf-8"),
                )


if __name__ == "__main__":
    unittest.main()
