"""Pure standard-library FinOps cost calculation and schema constants."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

MODELS_COLUMNS: tuple[str, ...] = (
    "model_id",
    "provider",
    "model_name",
    "tier",
    "input_cost_per_1m",
    "output_cost_per_1m",
    "context_window",
)

TEAMS_COLUMNS: tuple[str, ...] = (
    "team_id",
    "team_name",
    "department",
    "monthly_budget_usd",
    "owner_email",
)

LLM_REQUESTS_BASE_FIELDS: tuple[str, ...] = (
    "request_id",
    "request_timestamp",
    "team_id",
    "model_id",
    "application_name",
    "environment",
    "status",
    "input_tokens",
    "output_tokens",
    "latency_ms",
    "user_feedback",
)

LLM_REQUESTS_EVOLVED_FIELDS: tuple[str, ...] = LLM_REQUESTS_BASE_FIELDS + (
    "cached_tokens",
    "reasoning_tokens",
)

VALID_ENVIRONMENTS: tuple[str, ...] = ("prod", "staging")
VALID_STATUSES: tuple[str, ...] = ("success", "error", "timeout")
VALID_FEEDBACK: tuple[str | None, ...] = ("positive", "negative", None)

REFERENCE_END_TIMESTAMP = datetime(2026, 12, 4, 23, 59, 59, tzinfo=timezone.utc)
LOOKBACK_DAYS = 60

MODELS_CATALOG: tuple[dict[str, Any], ...] = (
    {
        "model_id": "gemini-2.5-pro",
        "provider": "Google",
        "model_name": "Gemini 2.5 Pro",
        "tier": "flagship",
        "input_cost_per_1m": 1.25,
        "output_cost_per_1m": 10.00,
        "context_window": 1048576,
    },
    {
        "model_id": "gemini-2.5-flash",
        "provider": "Google",
        "model_name": "Gemini 2.5 Flash",
        "tier": "fast",
        "input_cost_per_1m": 0.15,
        "output_cost_per_1m": 0.60,
        "context_window": 1048576,
    },
    {
        "model_id": "gpt-4.1",
        "provider": "OpenAI",
        "model_name": "GPT-4.1",
        "tier": "flagship",
        "input_cost_per_1m": 2.00,
        "output_cost_per_1m": 8.00,
        "context_window": 1047576,
    },
    {
        "model_id": "gpt-4.1-mini",
        "provider": "OpenAI",
        "model_name": "GPT-4.1 mini",
        "tier": "fast",
        "input_cost_per_1m": 0.40,
        "output_cost_per_1m": 1.60,
        "context_window": 1047576,
    },
    {
        "model_id": "claude-3.7-sonnet",
        "provider": "Anthropic",
        "model_name": "Claude 3.7 Sonnet",
        "tier": "flagship",
        "input_cost_per_1m": 3.00,
        "output_cost_per_1m": 15.00,
        "context_window": 200000,
    },
    {
        "model_id": "claude-3.5-haiku",
        "provider": "Anthropic",
        "model_name": "Claude 3.5 Haiku",
        "tier": "fast",
        "input_cost_per_1m": 0.80,
        "output_cost_per_1m": 4.00,
        "context_window": 200000,
    },
)

TEAMS_CATALOG: tuple[dict[str, Any], ...] = (
    {
        "team_id": "team_support",
        "team_name": "Customer Support AI",
        "department": "Customer Operations",
        "monthly_budget_usd": 2500.00,
        "owner_email": "support-ai-owner@company.example",
    },
    {
        "team_id": "team_eng",
        "team_name": "Developer Platform",
        "department": "Engineering",
        "monthly_budget_usd": 5000.00,
        "owner_email": "eng-platform-owner@company.example",
    },
    {
        "team_id": "team_marketing",
        "team_name": "Growth & Content",
        "department": "Marketing",
        "monthly_budget_usd": 1500.00,
        "owner_email": "marketing-ai-owner@company.example",
    },
    {
        "team_id": "team_risk",
        "team_name": "Fraud & Risk Analytics",
        "department": "Risk & Compliance",
        "monthly_budget_usd": 3500.00,
        "owner_email": "risk-analytics-owner@company.example",
    },
    {
        "team_id": "team_data",
        "team_name": "Data & BI Intelligence",
        "department": "Data Platform",
        "monthly_budget_usd": 4000.00,
        "owner_email": "data-platform-owner@company.example",
    },
)

TEAM_APPLICATIONS: dict[str, tuple[str, ...]] = {
    "team_support": ("support-chatbot", "ticket-triage"),
    "team_eng": ("code-reviewer", "pr-assistant"),
    "team_marketing": ("campaign-copywriter", "seo-optimizer"),
    "team_risk": ("fraud-scorer", "kyc-verifier"),
    "team_data": ("sql-copilot", "doc-summarizer"),
}


def _to_non_negative_float(value: int | float | None) -> float:
    if value is None:
        return 0.0
    return max(0.0, float(value))


def calculate_cost_usd(
    input_tokens: int | float | None,
    output_tokens: int | float | None,
    input_cost_per_1m: int | float | None,
    output_cost_per_1m: int | float | None,
    cached_tokens: int | float | None = 0,
) -> float:
    """Compute request cost in USD with a 50% discount on cached input tokens.

    Cached tokens are treated as a subset of ``input_tokens`` (clamped to
    ``[0, input_tokens]``). Negative token counts or rates are clamped to 0, and
    the final cost is clamped to ``>= 0.0``.
    """
    safe_input = _to_non_negative_float(input_tokens)
    safe_output = _to_non_negative_float(output_tokens)
    safe_input_rate = _to_non_negative_float(input_cost_per_1m)
    safe_output_rate = _to_non_negative_float(output_cost_per_1m)
    safe_cached = min(_to_non_negative_float(cached_tokens), safe_input)

    uncached_input = safe_input - safe_cached
    input_cost = (uncached_input + 0.5 * safe_cached) * (safe_input_rate / 1_000_000.0)
    output_cost = safe_output * (safe_output_rate / 1_000_000.0)
    return max(0.0, input_cost + output_cost)
