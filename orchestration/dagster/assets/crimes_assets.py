from dagster import asset

from ingestion.ingest_crimes import run as ingest_crimes
from preprocessing.clean_crimes import run as clean_crimes
from analysis.export_crimes import run as export_crimes


@asset(description="Chicago crimes end-to-end pipeline")
def crimes_pipeline():
    """
    End-to-end crimes pipeline:
    CSV → Postgres raw → clean → daily → CSV
    """
    ingest_crimes()
    clean_crimes()
    export_crimes()
