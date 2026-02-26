import sys
from pathlib import Path

from dagster import Definitions

# Ensure project root (containing src/) is on sys.path for module imports
PROJECT_ROOT = Path(__file__).resolve().parents[2]
SRC_DIR = PROJECT_ROOT / "src"
for p in (PROJECT_ROOT, SRC_DIR):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from orchestration.dagster.assets.weather_assets import weather_pipeline
from orchestration.dagster.assets.crashes_assets import crashes_pipeline
from orchestration.dagster.assets.crimes_assets import crimes_pipeline
from orchestration.dagster.assets.merge_assets import merge_pipeline


defs = Definitions(
    assets=[
        weather_pipeline,
        crashes_pipeline,
        crimes_pipeline,
        merge_pipeline,
    ]
)
