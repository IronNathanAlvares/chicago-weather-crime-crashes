from dagster import asset

# Weather pipeline imports
from ingestion.ingest_weather import run as ingest_weather
from preprocessing.clean_weather import run as clean_weather
from analysis.export_weather import run as export_weather


@asset(description="Chicago weather end-to-end pipeline")
def weather_pipeline():
    """
    End-to-end weather pipeline:
    API → MongoDB raw → clean → daily → CSV
    """
    ingest_weather()
    clean_weather()
    export_weather()
