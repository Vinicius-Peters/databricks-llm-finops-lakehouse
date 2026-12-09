# Architecture Decision Records (ADRs): Databricks LLM FinOps Lakehouse

This document records the six core architectural decisions behind **Databricks LLM FinOps Lakehouse**, summarizing the context and the technical decision adopted for each layer of the architecture.

---

## ADR-01: Databricks Free Edition (Serverless + Managed Volumes)

- **Context:** The project needed to run a complete cloud Lakehouse pipeline (Unity Catalog, incremental ingestion with Auto Loader (`cloudFiles`), Lakeflow Spark Declarative Pipelines, Serverless SQL Warehouse, and AI/BI Genie) without unexpected cloud bills or getting blocked by free-tier vCPU quota limits.
- **Decision:** Adopt **Databricks Free Edition** with **100% Serverless** compute (`serverless: true` on the pipeline, `performance_target: STANDARD` on the job, and `Serverless Starter Warehouse` `f11a1cd5d28bb67d`) and **Unity Catalog Managed Volumes** (`workspace.llm_finops_landing.raw_files`) as the landing zone.

---

## ADR-02: LLM FinOps & Observability Domain + Deterministic 3-Batch Synthetic Generator

- **Context:** Projects built on static CSVs tend to become one-off batch (`overwrite`) pipelines that fail to demonstrate how a Lakehouse handles files arriving over time, duplicate retries, corrupted rows, and schema evolution.
- **Decision:** Build the project around the **LLM FinOps & Observability** domain (tracking token costs, P50/P95 latency, errors/timeouts, user feedback, and team budgets) paired with a **deterministic synthetic generator (`seed=42`) producing 3 progressive batches** in [generate_batch.py](../data_generator/generate_batch.py) and [finops_utils.py](../data_generator/finops_utils.py).

---

## ADR-03: Auto Loader (`cloudFiles`) with `schemaEvolutionMode=addNewColumns` and `_rescued_data`

- **Context:** Telemetry NDJSON files and catalog CSVs arrive incrementally in the Volume `/Volumes/workspace/llm_finops_landing/raw_files`. In addition, LLM providers introduce new payload metrics over time (such as `cached_tokens` and `reasoning_tokens` in Batch 3), and occasional serialization bugs produce invalid data types.
- **Decision:** Standardize the entire Bronze layer in [bronze_autoloader.py](../src/pipelines/bronze_autoloader.py) using **Auto Loader (`spark.readStream.format("cloudFiles")`)** with:
  - `cloudFiles.schemaEvolutionMode = "addNewColumns"`
  - `cloudFiles.inferColumnTypes = "true"`
  - `rescuedDataColumn = "_rescued_data"`
  - Technical lineage columns: `_ingested_at` and `_source_file` (`_metadata.file_path`).

---

## ADR-04: Lakeflow Spark Declarative Pipelines + Quarantine Table

- **Context:** In FinOps data pipelines, silently dropping invalid rows without traceability makes it impossible to explain why certain requests were excluded from counts. On the other hand, failing the entire pipeline because of a single malformed record stalls observability.
- **Decision:** Implement declarative orchestration with **Lakeflow Spark Declarative Pipelines** (`from pyspark import pipelines as dp`, `serverless: true`), combining:
  - `@dp.expect_all_or_drop(LLM_REQUEST_QUALITY_RULES)` on the clean table `workspace.llm_finops_silver.llm_requests` (with `dropDuplicates(["request_id"])`);
  - A companion **Quarantine** table (`workspace.llm_finops_silver.llm_requests_quarantine`) fed by the same base transformation `_prepare_llm_requests_stream()`, recording concatenated `quarantine_reason` values (e.g., `invalid_or_unknown_model_id; invalid_output_tokens`, `invalid_latency_ms; rescued_data_present`) and `quarantined_at`.

---

## ADR-05: Star Schema + `mart_finops_daily` + Unity Catalog Comments + AI/BI Genie `column_configs`

- **Context:** Even a Gold layer well modeled for SQL analysts can mislead a Text-to-SQL assistant (AI/BI Genie) into subtle business mistakes, especially summing a monthly budget repeated across daily rows (**fan-out**) or averaging daily pre-aggregated P95 latency values.
- **Decision:** Build the Gold layer in [gold_finops_model.sql](../src/pipelines/gold_finops_model.sql) as a **Star Schema** (`dim_models`, `dim_teams`, `dim_date`, `fct_llm_requests`) **plus** an executive aggregate mart (`mart_finops_daily`), complemented by:
  1. **Rich table and column comments in Unity Catalog** (including USD/ms units and calculation rules);
  2. **Explicit routing instructions** in [instructions.md](../genie/instructions.md), 8 certified queries in [certified_queries.sql](../genie/certified_queries.sql), and `column_configs` metadata in [genie_space.json](../genie/genie_space.json) (with business synonyms, `enable_entity_matching: true`, and `enable_format_assistance: true`, sorted alphabetically by `column_name` as required by the Genie API).

---

## ADR-06: Databricks Asset Bundles (DABs) + GitHub Issues

- **Context:** Pipelines and Jobs created manually in the Databricks web UI cannot be version-controlled, lack code review, and make it hard to reproduce the environment in another catalog or workspace.
- **Decision:** Define all data infrastructure and execution workflows as code using **Databricks Asset Bundles (DABs)** ([databricks.yml](../databricks.yml), [llm_finops.pipeline.yml](../resources/llm_finops.pipeline.yml), and [llm_finops.job.yml](../resources/llm_finops.job.yml)), and track delivery through **GitHub Issues** and **Pull Requests** validated by **GitHub Actions CI**.
