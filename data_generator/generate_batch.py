"""Deterministic synthetic data generator for LLM FinOps Lakehouse batches."""

from __future__ import annotations

import argparse
import csv
from datetime import timedelta
import json
from pathlib import Path
import random
import sys
from typing import Any

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from data_generator.finops_utils import (
    LOOKBACK_DAYS,
    MODELS_CATALOG,
    MODELS_COLUMNS,
    REFERENCE_END_TIMESTAMP,
    TEAM_APPLICATIONS,
    TEAMS_CATALOG,
    TEAMS_COLUMNS,
    VALID_ENVIRONMENTS,
    VALID_FEEDBACK,
    VALID_STATUSES,
)

MODEL_IDS: tuple[str, ...] = tuple(m["model_id"] for m in MODELS_CATALOG)
TEAM_IDS: tuple[str, ...] = tuple(t["team_id"] for t in TEAMS_CATALOG)

BATCH_1_VALID_COUNT = 2000
BATCH_2_VALID_COUNT = 300
BATCH_2_DUPLICATE_COUNT = 25
BATCH_2_DIRTY_PER_TYPE = 10
BATCH_3_VALID_COUNT = 300
BATCH_3_MALFORMED_COUNT = 10


def _random_timestamp(rng: random.Random, lookback_days: int) -> str:
    """Return an ISO-8601 UTC timestamp within ``lookback_days`` of reference end."""
    max_seconds = max(1, lookback_days * 86400 - 1)
    dt = REFERENCE_END_TIMESTAMP - timedelta(seconds=rng.randint(0, max_seconds))
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _build_valid_event(
    rng: random.Random,
    request_id: str,
    lookback_days: int = LOOKBACK_DAYS,
    evolved: bool = False,
) -> dict[str, Any]:
    """Build a single clean LLM request event."""
    team_id = rng.choice(TEAM_IDS)
    model_id = rng.choice(MODEL_IDS)
    application_name = rng.choice(TEAM_APPLICATIONS[team_id])
    environment = rng.choices(VALID_ENVIRONMENTS, weights=(80, 20), k=1)[0]
    status = rng.choices(VALID_STATUSES, weights=(92, 5, 3), k=1)[0]

    input_tokens = rng.randint(50, 8000)
    if status == "success":
        output_tokens = rng.randint(20, 2000)
        latency_ms = rng.randint(180, 4500)
        user_feedback = rng.choices(VALID_FEEDBACK, weights=(35, 10, 55), k=1)[0]
    else:
        output_tokens = 0
        latency_ms = (
            rng.randint(10000, 30000)
            if status == "timeout"
            else rng.randint(100, 2500)
        )
        user_feedback = rng.choices(("negative", None), weights=(40, 60), k=1)[0]

    event: dict[str, Any] = {
        "request_id": request_id,
        "request_timestamp": _random_timestamp(rng, lookback_days),
        "team_id": team_id,
        "model_id": model_id,
        "application_name": application_name,
        "environment": environment,
        "status": status,
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "latency_ms": latency_ms,
        "user_feedback": user_feedback,
    }

    if evolved:
        has_cache = rng.random() < 0.6
        cached_tokens = rng.randint(0, input_tokens) if has_cache else 0
        is_flagship = model_id in ("gemini-2.5-pro", "gpt-4.1", "claude-3.7-sonnet")
        reasoning_tokens = (
            rng.randint(0, 1500) if (status == "success" and is_flagship) else 0
        )
        event["cached_tokens"] = cached_tokens
        event["reasoning_tokens"] = reasoning_tokens

    return event


def _write_csv(
    path: Path, fieldnames: tuple[str, ...], rows: tuple[dict[str, Any], ...]
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(fieldnames))
        writer.writeheader()
        writer.writerows(rows)


def _write_ndjson(path: Path, records: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as fh:
        for record in records:
            fh.write(json.dumps(record, separators=(",", ":")) + "\n")


def _generate_batch_1_events(seed: int, count: int = BATCH_1_VALID_COUNT) -> list[dict[str, Any]]:
    rng = random.Random(seed + 1)
    return [
        _build_valid_event(rng, f"req_b1_{idx:05d}", lookback_days=LOOKBACK_DAYS)
        for idx in range(1, count + 1)
    ]


def generate_batch_1(output_dir: Path, seed: int = 42) -> list[Path]:
    """Generate Batch 1 reference CSVs and 2,000 clean base LLM request events."""
    models_path = output_dir / "models" / "models.csv"
    teams_path = output_dir / "teams" / "teams.csv"
    requests_path = output_dir / "llm_requests" / "llm_requests_batch_01.json"

    _write_csv(models_path, MODELS_COLUMNS, MODELS_CATALOG)
    _write_csv(teams_path, TEAMS_COLUMNS, TEAMS_CATALOG)
    _write_ndjson(requests_path, _generate_batch_1_events(seed))
    return [models_path, teams_path, requests_path]


def generate_batch_2(output_dir: Path, seed: int = 42) -> list[Path]:
    """Generate Batch 2 with 300 valid events, 25 retries, and 30 dirty records."""
    rng = random.Random(seed + 2)
    records: list[dict[str, Any]] = [
        _build_valid_event(rng, f"req_b2_{idx:05d}", lookback_days=7)
        for idx in range(1, BATCH_2_VALID_COUNT + 1)
    ]

    # Exact duplicate request_id retries matching Batch 1's first 25 records.
    records.extend(_generate_batch_1_events(seed, count=BATCH_2_DUPLICATE_COUNT))

    dirty_specs: tuple[dict[str, Any], ...] = (
        {"latency_ms": -150},
        {"input_tokens": None},
        {"model_id": "unknown-model-99", "output_tokens": -50},
    )
    dirty_idx = 1
    for overrides in dirty_specs:
        for _ in range(BATCH_2_DIRTY_PER_TYPE):
            record = _build_valid_event(
                rng, f"req_b2_dirty_{dirty_idx:05d}", lookback_days=7
            )
            record.update(overrides)
            records.append(record)
            dirty_idx += 1

    requests_path = output_dir / "llm_requests" / "llm_requests_batch_02.json"
    _write_ndjson(requests_path, records)
    return [requests_path]


def generate_batch_3(output_dir: Path, seed: int = 42) -> list[Path]:
    """Generate Batch 3 with 300 evolved-schema events and 10 malformed records."""
    rng = random.Random(seed + 3)
    records: list[dict[str, Any]] = [
        _build_valid_event(rng, f"req_b3_{idx:05d}", lookback_days=2, evolved=True)
        for idx in range(1, BATCH_3_VALID_COUNT + 1)
    ]

    malformed_overrides: tuple[dict[str, Any], ...] = (
        {"input_tokens": "corrupted_value"},
        {"latency_ms": "NaN_error"},
    )
    for idx in range(1, BATCH_3_MALFORMED_COUNT + 1):
        record = _build_valid_event(
            rng, f"req_b3_malformed_{idx:05d}", lookback_days=2, evolved=True
        )
        record.update(malformed_overrides[(idx - 1) % len(malformed_overrides)])
        records.append(record)

    requests_path = output_dir / "llm_requests" / "llm_requests_batch_03.json"
    _write_ndjson(requests_path, records)
    return [requests_path]


def generate_batch(batch: int, output_dir: Path, seed: int = 42) -> list[Path]:
    """Dispatch batch generation for batch 1, 2, or 3."""
    generators = {
        1: generate_batch_1,
        2: generate_batch_2,
        3: generate_batch_3,
    }
    if batch not in generators:
        raise ValueError(f"Unsupported batch number: {batch}. Expected 1, 2, or 3.")
    return generators[batch](output_dir, seed=seed)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate deterministic synthetic data batches for LLM FinOps Lakehouse."
    )
    parser.add_argument(
        "--batch",
        type=int,
        choices=[1, 2, 3],
        required=True,
        help="Batch number to generate (1=Base, 2=Increment+Dirty, 3=SchemaEvolution+Malformed).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("data_output"),
        help="Destination directory for generated files (default: data_output).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Deterministic random seed (default: 42).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    written_files = generate_batch(args.batch, args.output_dir, seed=args.seed)
    for file_path in written_files:
        print(f"Generated {file_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
