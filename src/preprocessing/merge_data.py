import pandas as pd
from pathlib import Path

from utils.config import PROCESSED_DATA_DIR


def _find_date_column(df: pd.DataFrame, candidates: list[str]) -> str:
    for c in candidates:
        if c in df.columns:
            return c
    raise ValueError(f"Could not find a date column. Existing columns={list(df.columns)}")


def run() -> None:
    processed = Path(PROCESSED_DATA_DIR)

    weather_path = processed / "clean_weather_daily.csv"
    crashes_path = processed / "clean_crashes_daily.csv"
    crimes_path = processed / "clean_crimes_daily.csv"

    # 1) Load
    w = pd.read_csv(weather_path)
    c = pd.read_csv(crashes_path)
    r = pd.read_csv(crimes_path)

    # 2) Standardize date column name to "date"
    w_date = _find_date_column(w, ["date", "day", "timestamp", "datetime"])
    c_date = _find_date_column(c, ["crash_date", "date"])
    r_date = _find_date_column(r, ["crime_date", "date"])

    w = w.rename(columns={w_date: "date"})
    c = c.rename(columns={c_date: "date"})
    r = r.rename(columns={r_date: "date"})

    # 3) Parse date
    w["date"] = pd.to_datetime(w["date"], errors="coerce").dt.date
    c["date"] = pd.to_datetime(c["date"], errors="coerce").dt.date
    r["date"] = pd.to_datetime(r["date"], errors="coerce").dt.date

    w = w.dropna(subset=["date"])
    c = c.dropna(subset=["date"])
    r = r.dropna(subset=["date"])

    # 4) Merge (inner join = only overlapping dates)
    merged = w.merge(c, on="date", how="inner").merge(r, on="date", how="inner")

    # 5) Sort and save
    merged = merged.sort_values("date")
    out_path = processed / "merged_data.csv"
    merged.to_csv(out_path, index=False)

    print(f"[merge] saved: {out_path}")
    print(f"[merge] rows={len(merged)} cols={len(merged.columns)}")


if __name__ == "__main__":
    run()
