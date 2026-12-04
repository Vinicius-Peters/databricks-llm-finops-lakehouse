"""Silver layer transformations, data quality expectations, and quarantine routing.

Cleans and deduplicates model/team reference tables and LLM telemetry requests,
handles schema evolution columns (cached_tokens, reasoning_tokens) safely across
batches, computes token totals and cost_usd (with 50% discount on cached_tokens),
enforces SDP expectations, and routes rejected records to quarantine.
"""

from pyspark import pipelines as dp
from pyspark.sql import Column, DataFrame, Window, functions as F

catalog = spark.conf.get("catalog", "workspace")
bronze_schema = spark.conf.get("bronze_schema", "llm_finops_bronze")
silver_schema = spark.conf.get("silver_schema", "llm_finops_silver")

BRONZE_LLM_REQUESTS = f"{catalog}.{bronze_schema}.llm_requests_raw"
BRONZE_MODELS = f"{catalog}.{bronze_schema}.models_raw"
BRONZE_TEAMS = f"{catalog}.{bronze_schema}.teams_raw"

SILVER_MODELS = f"{catalog}.{silver_schema}.models"
SILVER_TEAMS = f"{catalog}.{silver_schema}.teams"
SILVER_LLM_REQUESTS = f"{catalog}.{silver_schema}.llm_requests"
SILVER_LLM_REQUESTS_QUARANTINE = f"{catalog}.{silver_schema}.llm_requests_quarantine"

LLM_REQUEST_QUALITY_RULES = {
    "valid_request_id": "request_id IS NOT NULL AND length(trim(request_id)) > 0",
    "valid_request_timestamp": "request_timestamp IS NOT NULL",
    "valid_model_id": "model_id IS NOT NULL AND cost_usd IS NOT NULL",
    "valid_input_tokens": "input_tokens IS NOT NULL AND input_tokens >= 0",
    "valid_output_tokens": "output_tokens IS NOT NULL AND output_tokens >= 0",
    "valid_latency_ms": "latency_ms IS NOT NULL AND latency_ms > 0",
    "no_rescued_data": "_rescued_data IS NULL",
}


def _first_present_col(df: DataFrame, candidates: list[str], target_type: str, scale: float = 1.0) -> Column:
    """Return the first matching column safely cast to target_type, or NULL if absent."""
    for name in candidates:
        if name in df.columns:
            expr = F.expr(f"try_cast(`{name}` AS {target_type})")
            return expr * F.lit(scale) if scale != 1.0 else expr
    return F.lit(None).cast(target_type)


def _optional_str_col(df: DataFrame, col_name: str) -> Column:
    """Return trimmed string column if present in DataFrame, else NULL string."""
    if col_name in df.columns:
        return F.trim(F.col(col_name).cast("string"))
    return F.lit(None).cast("string")


def _optional_token_col(df: DataFrame, col_name: str) -> Column:
    """Return non-null BIGINT token count defaulting to 0 when column is absent or null."""
    if col_name in df.columns:
        return F.coalesce(F.expr(f"try_cast(`{col_name}` AS BIGINT)"), F.lit(0))
    return F.lit(0).cast("bigint")


def _dedup_latest(df: DataFrame, key_col: str) -> DataFrame:
    """Deduplicate a batch DataFrame by key_col, keeping the most recently ingested row."""
    window = Window.partitionBy(key_col).orderBy(F.col("_ingested_at").desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(window)).filter(F.col("_rn") == 1).drop("_rn")


@dp.materialized_view(
    name=SILVER_MODELS,
    comment="Cleaned and deduplicated LLM model catalog with normalized per-1M token pricing.",
    cluster_by=["model_id"],
)
@dp.expect_or_drop("valid_model_id", "model_id IS NOT NULL AND length(trim(model_id)) > 0")
@dp.expect_or_drop("valid_input_cost", "input_cost_per_1m IS NOT NULL AND input_cost_per_1m >= 0")
@dp.expect_or_drop("valid_output_cost", "output_cost_per_1m IS NOT NULL AND output_cost_per_1m >= 0")
@dp.expect_or_drop("no_rescued_data", "_rescued_data IS NULL")
def silver_models() -> DataFrame:
    """Clean, type-cast, and deduplicate model catalog records from Bronze."""
    raw = spark.read.table(BRONZE_MODELS)

    if any(c in raw.columns for c in ("input_cost_per_1m", "input_cost_per_1m_tokens", "input_price_per_1m")):
        input_cost = _first_present_col(
            raw, ["input_cost_per_1m", "input_cost_per_1m_tokens", "input_price_per_1m"], "DOUBLE"
        )
    else:
        input_cost = _first_present_col(
            raw, ["input_cost_per_1k_tokens", "input_cost_per_1k", "input_price_per_1k"], "DOUBLE", scale=1000.0
        )

    if any(c in raw.columns for c in ("output_cost_per_1m", "output_cost_per_1m_tokens", "output_price_per_1m")):
        output_cost = _first_present_col(
            raw, ["output_cost_per_1m", "output_cost_per_1m_tokens", "output_price_per_1m"], "DOUBLE"
        )
    else:
        output_cost = _first_present_col(
            raw, ["output_cost_per_1k_tokens", "output_cost_per_1k", "output_price_per_1k"], "DOUBLE", scale=1000.0
        )

    cleaned = raw.select(
        _optional_str_col(raw, "model_id").alias("model_id"),
        F.coalesce(_optional_str_col(raw, "model_name"), _optional_str_col(raw, "model_id")).alias("model_name"),
        _optional_str_col(raw, "provider").alias("provider"),
        _optional_str_col(raw, "tier").alias("tier"),
        input_cost.alias("input_cost_per_1m"),
        output_cost.alias("output_cost_per_1m"),
        _first_present_col(raw, ["context_window", "max_context_tokens"], "BIGINT").alias("context_window"),
        (F.col("_rescued_data").cast("string") if "_rescued_data" in raw.columns else F.lit(None).cast("string")).alias("_rescued_data"),
        F.col("_ingested_at"),
        F.col("_source_file"),
    )
    return _dedup_latest(cleaned, "model_id")


@dp.materialized_view(
    name=SILVER_TEAMS,
    comment="Cleaned and deduplicated team reference table with monthly FinOps budgets.",
    cluster_by=["team_id"],
)
@dp.expect_or_drop("valid_team_id", "team_id IS NOT NULL AND length(trim(team_id)) > 0")
@dp.expect_or_drop("valid_budget", "monthly_budget_usd IS NOT NULL AND monthly_budget_usd >= 0")
@dp.expect_or_drop("no_rescued_data", "_rescued_data IS NULL")
def silver_teams() -> DataFrame:
    """Clean, type-cast, and deduplicate team records from Bronze."""
    raw = spark.read.table(BRONZE_TEAMS)
    cleaned = raw.select(
        _optional_str_col(raw, "team_id").alias("team_id"),
        F.coalesce(_optional_str_col(raw, "team_name"), _optional_str_col(raw, "team_id")).alias("team_name"),
        _optional_str_col(raw, "department").alias("department"),
        _first_present_col(raw, ["monthly_budget_usd", "monthly_budget"], "DOUBLE").alias("monthly_budget_usd"),
        _optional_str_col(raw, "owner_email").alias("owner_email"),
        (F.col("_rescued_data").cast("string") if "_rescued_data" in raw.columns else F.lit(None).cast("string")).alias("_rescued_data"),
        F.col("_ingested_at"),
        F.col("_source_file"),
    )
    return _dedup_latest(cleaned, "team_id")


def _prepare_llm_requests_stream() -> DataFrame:
    """Normalize, enrich with model pricing, and compute token/cost metrics for request stream."""
    raw = spark.readStream.table(BRONZE_LLM_REQUESTS)
    models = spark.read.table(SILVER_MODELS).select(
        F.col("model_id").alias("_catalog_model_id"),
        F.col("input_cost_per_1m"),
        F.col("output_cost_per_1m"),
    )

    rescued_col = (
        F.col("_rescued_data").cast("string")
        if "_rescued_data" in raw.columns
        else F.lit(None).cast("string")
    )

    typed = raw.select(
        _optional_str_col(raw, "request_id").alias("request_id"),
        F.expr("try_to_timestamp(CAST(request_timestamp AS STRING))").alias("request_timestamp"),
        _optional_str_col(raw, "team_id").alias("team_id"),
        _optional_str_col(raw, "model_id").alias("model_id"),
        _optional_str_col(raw, "application_name").alias("application_name"),
        _optional_str_col(raw, "environment").alias("environment"),
        _optional_str_col(raw, "status").alias("status"),
        F.expr("try_cast(input_tokens AS BIGINT)").alias("input_tokens"),
        F.expr("try_cast(output_tokens AS BIGINT)").alias("output_tokens"),
        _optional_token_col(raw, "cached_tokens").alias("cached_tokens"),
        _optional_token_col(raw, "reasoning_tokens").alias("reasoning_tokens"),
        F.expr("try_cast(latency_ms AS DOUBLE)").alias("latency_ms"),
        _optional_str_col(raw, "user_feedback").alias("user_feedback"),
        rescued_col.alias("_rescued_data"),
        F.col("_ingested_at"),
        F.col("_source_file"),
    )

    enriched = typed.join(models, typed.model_id == models._catalog_model_id, "left")

    clamped_cached = F.least(F.greatest(F.col("cached_tokens"), F.lit(0)), F.greatest(F.col("input_tokens"), F.lit(0)))
    non_cached_input = F.greatest(F.col("input_tokens") - clamped_cached, F.lit(0))
    effective_input = non_cached_input + (clamped_cached * F.lit(0.5))
    computed_cost = F.greatest(
        (
            (effective_input * F.col("input_cost_per_1m"))
            + (F.col("output_tokens") * F.col("output_cost_per_1m"))
        )
        / F.lit(1_000_000.0),
        F.lit(0.0),
    )

    return (
        enriched.withColumn("total_tokens", F.col("input_tokens") + F.col("output_tokens"))
        .withColumn("cost_usd", F.when(F.col("_catalog_model_id").isNotNull(), computed_cost))
        .withColumn("_is_valid_model", F.col("_catalog_model_id").isNotNull())
        .drop("_catalog_model_id", "input_cost_per_1m", "output_cost_per_1m")
    )


@dp.table(
    name=SILVER_LLM_REQUESTS,
    comment="Cleaned, validated, deduplicated, and cost-enriched LLM telemetry requests.",
    cluster_by=["model_id", "team_id"],
)
@dp.expect_all_or_drop(LLM_REQUEST_QUALITY_RULES)
def silver_llm_requests() -> DataFrame:
    """Produce clean Silver LLM requests passing all quality expectations."""
    return (
        _prepare_llm_requests_stream()
        .drop("_is_valid_model")
        .dropDuplicates(["request_id"])
    )


@dp.table(
    name=SILVER_LLM_REQUESTS_QUARANTINE,
    comment="Quarantined LLM telemetry records failing schema parsing or data quality expectations.",
    cluster_by_auto=True,
)
def silver_llm_requests_quarantine() -> DataFrame:
    """Capture invalid or rescued LLM request records with explicit quarantine reasons."""
    df = _prepare_llm_requests_stream()

    quarantine_reason = F.concat_ws(
        "; ",
        F.when(
            F.col("request_id").isNull() | (F.length(F.trim(F.col("request_id"))) == 0),
            F.lit("missing_or_empty_request_id"),
        ),
        F.when(F.col("request_timestamp").isNull(), F.lit("invalid_request_timestamp")),
        F.when(~F.col("_is_valid_model"), F.lit("invalid_or_unknown_model_id")),
        F.when(
            F.col("input_tokens").isNull() | (F.col("input_tokens") < 0),
            F.lit("invalid_input_tokens"),
        ),
        F.when(
            F.col("output_tokens").isNull() | (F.col("output_tokens") < 0),
            F.lit("invalid_output_tokens"),
        ),
        F.when(
            F.col("latency_ms").isNull() | (F.col("latency_ms") <= 0),
            F.lit("invalid_latency_ms"),
        ),
        F.when(F.col("_rescued_data").isNotNull(), F.lit("rescued_data_present")),
    )

    return (
        df.withColumn("quarantine_reason", quarantine_reason)
        .filter(F.length(F.col("quarantine_reason")) > 0)
        .withColumn("quarantined_at", F.current_timestamp())
        .drop("_is_valid_model")
    )
