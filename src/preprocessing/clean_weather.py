"""
Weather preprocessing pipeline.

- Loads raw weather data from MongoDB
- Cleans hourly observations using pandas
- Aggregates daily statistics
- Saves daily clean data back to MongoDB
"""

import pandas as pd

from storage.store_nosql import get_collection


RAW_COLLECTION = "weather_raw"
CLEAN_COLLECTION = "weather_clean"


# 1. Load raw MongoDB data → DataFrame


def load_raw_weather() -> pd.DataFrame:
    """
    Load raw weather documents from MongoDB into a pandas DataFrame.
    """
    col = get_collection(RAW_COLLECTION)
    docs = list(col.find({}, {"_id": 0}))

    records = []
    for d in docs:
        r = d.get("raw", [])
        if not r:
            continue

        record = {
            "timestamp": r[9],
            "air_temp": r[10],
            "humidity": r[12],
            "precip_accum": r[15],
            "wind_speed": r[18],
            "pressure": r[20],
            "solar_rad": r[21],
        }
        records.append(record)

    return pd.DataFrame(records)


# 2. Hourly cleaning


def clean_hourly(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean hourly weather observations.
    """
    df = df.copy()

    # Parse timestamp
    df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
    df = df.dropna(subset=["timestamp"]).sort_values("timestamp")

    numeric_cols = [
        "air_temp",
        "humidity",
        "precip_accum",
        "wind_speed",
        "pressure",
        "solar_rad",
    ]

    for col in numeric_cols:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    # Rain cannot be negative
    df["precip_accum"] = df["precip_accum"].clip(lower=0)

    # Interpolate missing values
    df[numeric_cols] = df[numeric_cols].interpolate().ffill().bfill()

    return df


# 3. Daily aggregation


def aggregate_daily(df: pd.DataFrame) -> pd.DataFrame:
    """
    Aggregate hourly weather data into daily statistics.
    """
    df = df.copy()
    df["date"] = df["timestamp"].dt.date

    daily = (
        df.groupby("date")
        .agg(
            avg_temp=("air_temp", "mean"),
            avg_humidity=("humidity", "mean"),
            avg_wind=("wind_speed", "mean"),
            avg_pressure=("pressure", "mean"),
            total_rain=("precip_accum", "max"),
            avg_solar=("solar_rad", "mean"),
        )
        .reset_index()
    )

    return daily


# 4. Save daily clean data to MongoDB


def save_daily_to_mongo(df: pd.DataFrame) -> None:
    """
    Save daily aggregated weather data to MongoDB.
    """
    df_to_save = df.copy()
    df_to_save["date"] = df_to_save["date"].astype(str)

    col = get_collection(CLEAN_COLLECTION)
    col.delete_many({})  # deterministic
    if not df_to_save.empty:
        col.insert_many(df_to_save.to_dict(orient="records"))

    print(f"[weather][clean] saved {len(df_to_save)} daily records")



# 5. Run preprocessing


def run() -> None:
    """
    Execute weather preprocessing pipeline.
    """
    print("[weather] loading raw data...")
    df_raw = load_raw_weather()

    print("[weather] cleaning hourly data...")
    df_clean = clean_hourly(df_raw)

    print("[weather] aggregating daily data...")
    df_daily = aggregate_daily(df_clean)

    print("[weather] saving clean daily data to MongoDB...")
    save_daily_to_mongo(df_daily)

    print("[weather] preprocessing completed")


if __name__ == "__main__":
    run()
