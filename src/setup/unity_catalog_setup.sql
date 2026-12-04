-- Unity Catalog Setup for LLM FinOps Lakehouse (Catalog: workspace)

CREATE SCHEMA IF NOT EXISTS workspace.llm_finops_landing
COMMENT 'Landing zone schema hosting Managed Volumes for incremental raw LLM telemetry files.';

CREATE SCHEMA IF NOT EXISTS workspace.llm_finops_bronze
COMMENT 'Bronze layer schema: raw ingested LLM requests, models, and teams via Auto Loader (cloudFiles).';

CREATE SCHEMA IF NOT EXISTS workspace.llm_finops_silver
COMMENT 'Silver layer schema: cleaned, typed, deduplicated LLM telemetry with Data Quality Expectations and quarantine.';

CREATE SCHEMA IF NOT EXISTS workspace.llm_finops_gold
COMMENT 'Gold layer schema: dimensional Star Schema and daily FinOps marts optimized for AI/BI Genie.';

CREATE VOLUME IF NOT EXISTS workspace.llm_finops_landing.raw_files
COMMENT 'Managed Volume receiving incremental JSON/CSV batches (llm_requests, models, teams) ingested by Auto Loader.';
