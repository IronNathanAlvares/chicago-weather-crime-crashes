from dagster import asset

from preprocessing.merge_data import run as merge_data
from orchestration.dagster.assets.weather_assets import weather_pipeline
from orchestration.dagster.assets.crashes_assets import crashes_pipeline
from orchestration.dagster.assets.crimes_assets import crimes_pipeline


@asset(deps=[weather_pipeline, crashes_pipeline, crimes_pipeline], description="Merge daily weather, crashes, and crimes into merged_data.csv")
def merge_pipeline():
    """Merge daily outputs after all upstream pipelines succeed."""
    merge_data()
