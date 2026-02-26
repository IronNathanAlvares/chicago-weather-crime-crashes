"""
Crimes CSV export.
- Exports clean and daily crash data from PostgreSQL
- Output directory: data/processed/
"""

import pandas as pd
from utils.config import PROCESSED_DATA_DIR
from storage.store_sql import get_conn

# Run export

def run() -> None:
    conn = get_conn()

    df_clean = pd.read_sql(
        "SELECT * FROM crimes_clean ORDER BY crime_date, crime_datetime;",
        conn,
    )
    df_daily = pd.read_sql(
        "SELECT * FROM crimes_daily ORDER BY crime_date;",
        conn,
    )
    conn.close()

    df_clean.to_csv(PROCESSED_DATA_DIR / "clean_crimes.csv", index=False)
    df_daily.to_csv(PROCESSED_DATA_DIR / "clean_crimes_daily.csv", index=False)

    print("[crimes] CSV export completed")


if __name__ == "__main__":
    run()
