from dagster import asset

from ingestion.ingest_crashes import run as ingest_crashes
from preprocessing.clean_crashes import run as clean_crashes
from analysis.export_crashes import run as export_crashes


@asset(description="Chicago traffic crashes end-to-end pipeline")
def crashes_pipeline():
    """
    End-to-end crashes pipeline:
    CSV → Postgres raw → clean → daily → CSV
    """
    ingest_crashes()
    clean_crashes()
    export_crashes()
