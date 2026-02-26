"""
Crashes CSV export.
- Exports clean and daily crash data from PostgreSQL
- Output directory: data/processed/
"""

import pandas as pd

from utils.config import PROCESSED_DATA_DIR
from storage.store_sql import get_conn


CLEAN_TABLE = "crashes_clean"
DAILY_TABLE = "crashes_daily"


# Export helpers


def export_clean() -> None:
    """
    Export cleaned crash-level data to CSV.
    """
    conn = get_conn()
    df = pd.read_sql(
        f"SELECT * FROM {CLEAN_TABLE} ORDER BY crash_date, crash_datetime;",
        conn,
    )
    conn.close()

    output_path = PROCESSED_DATA_DIR / "clean_crashes.csv"
    df.to_csv(output_path, index=False)
    print(f"[crashes][export] clean CSV saved: {output_path}")


def export_daily() -> None:
    """
    Export daily aggregated crash data to CSV.
    """
    conn = get_conn()
    df = pd.read_sql(
        f"SELECT * FROM {DAILY_TABLE} ORDER BY crash_date;",
        conn,
    )
    conn.close()

    output_path = PROCESSED_DATA_DIR / "clean_crashes_daily.csv"
    df.to_csv(output_path, index=False)
    print(f"[crashes][export] daily CSV saved: {output_path}")


# Run export

def run() -> None:
    """
    Execute crashes CSV export pipeline.
    """
    print("[crashes] exporting clean data...")
    export_clean()

    print("[crashes] exporting daily data...")
    export_daily()

    print("[crashes] CSV export completed")


if __name__ == "__main__":
    run()
