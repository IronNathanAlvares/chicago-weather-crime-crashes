"""
Weather CSV export.
- Exports cleaned hourly and daily weather data to CSV files
- Output directory: data/processed/
"""

import pandas as pd

from utils.config import PROCESSED_DATA_DIR
from preprocessing.clean_weather import (
    load_raw_weather,
    clean_hourly,
    aggregate_daily,
)


# Export helpers

def export_hourly(df: pd.DataFrame) -> None:
    """
    Export cleaned hourly weather data to CSV.
    """
    output_path = PROCESSED_DATA_DIR / "clean_weather.csv"
    df.round(4).to_csv(output_path, index=False)
    print(f"[weather][export] hourly CSV saved: {output_path}")


def export_daily(df: pd.DataFrame) -> None:
    """
    Export daily aggregated weather data to CSV.
    """
    output_path = PROCESSED_DATA_DIR / "clean_weather_daily.csv"
    df.round(4).to_csv(output_path, index=False)
    print(f"[weather][export] daily CSV saved: {output_path}")



# Run export


def run() -> None:
    """
    Execute weather CSV export pipeline.
    """
    print("[weather] loading raw data...")
    df_raw = load_raw_weather()

    print("[weather] cleaning hourly data...")
    df_hourly = clean_hourly(df_raw)

    print("[weather] aggregating daily data...")
    df_daily = aggregate_daily(df_hourly)

    print("[weather] exporting CSV files...")
    export_hourly(df_hourly)
    export_daily(df_daily)

    print("[weather] CSV export completed")


if __name__ == "__main__":
    run()
