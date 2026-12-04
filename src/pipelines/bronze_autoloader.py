"""Bronze layer ingestion using Auto Loader (cloudFiles) for LLM FinOps Lakehouse.

Ingests incremental NDJSON LLM request telemetry and CSV dimension catalogs
(models, teams) from the Unity Catalog Managed Volume into raw Bronze
streaming tables with lineage metadata columns.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, functions as F

catalog = spark.conf.get("catalog", "workspace")
landing_schema = spark.conf.get("landing_schema", "llm_finops_landing")
bronze_schema = spark.conf.get("bronze_schema", "llm_finops_bronze")
volume_name = spark.conf.get("volume_name", "raw_files")

LANDING_BASE_PATH = f"/Volumes/{catalog}/{landing_schema}/{volume_name}"


def _read_cloud_files(subfolder: str, file_format: str, extra_options: dict[str, str] | None = None) -> DataFrame:
    """Read raw files incrementally from a landing volume subfolder using Auto Loader."""
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", file_format)
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("rescuedDataColumn", "_rescued_data")
    )
    for key, value in (extra_options or {}).items():
        reader = reader.option(key, value)

    return (
        reader.load(f"{LANDING_BASE_PATH}/{subfolder}")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )


@dp.table(
    name=f"{catalog}.{bronze_schema}.llm_requests_raw",
    comment="Raw LLM API request telemetry ingested incrementally from NDJSON files via Auto Loader.",
    cluster_by_auto=True,
)
def llm_requests_raw() -> DataFrame:
    """Ingest raw LLM request NDJSON files with schema inference and evolution."""
    return _read_cloud_files(subfolder="llm_requests", file_format="json")


@dp.table(
    name=f"{catalog}.{bronze_schema}.models_raw",
    comment="Raw LLM model catalog and token pricing ingested from CSV files via Auto Loader.",
)
def models_raw() -> DataFrame:
    """Ingest raw model catalog CSV files with header and inferred column types."""
    return _read_cloud_files(
        subfolder="models",
        file_format="csv",
        extra_options={"header": "true"},
    )


@dp.table(
    name=f"{catalog}.{bronze_schema}.teams_raw",
    comment="Raw team metadata and monthly FinOps budgets ingested from CSV files via Auto Loader.",
)
def teams_raw() -> DataFrame:
    """Ingest raw team metadata CSV files with header and inferred column types."""
    return _read_cloud_files(
        subfolder="teams",
        file_format="csv",
        extra_options={"header": "true"},
    )
