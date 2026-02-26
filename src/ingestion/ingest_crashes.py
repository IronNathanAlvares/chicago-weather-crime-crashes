"""
Crashes ingestion pipeline.

- Loads Chicago traffic crashes CSV
- Stores raw data into PostgreSQL (crashes_raw)
- Deterministic: truncates table before reload
"""

import pandas as pd
from psycopg2.extras import execute_values

from utils.config import CRASHES_CSV_PATH, CSV_CHUNK_SIZE
from storage.store_sql import get_conn


RAW_TABLE = "crashes_raw"


# 1. Ensure raw table exists

def ensure_raw_table() -> None:
    """
    Create crashes_raw table if it does not exist.
    All columns are stored as TEXT (schema-on-read).
    """
    sql = f"""
    CREATE TABLE IF NOT EXISTS {RAW_TABLE} (
        CRASH_RECORD_ID TEXT,
        CRASH_DATE TEXT,
        POSTED_SPEED_LIMIT TEXT,
        WEATHER_CONDITION TEXT,
        LIGHTING_CONDITION TEXT,
        FIRST_CRASH_TYPE TEXT,
        CRASH_TYPE TEXT,
        NUM_UNITS TEXT,
        INJURIES_TOTAL TEXT,
        INJURIES_FATAL TEXT,
        CRASH_HOUR TEXT,
        CRASH_DAY_OF_WEEK TEXT,
        LATITUDE TEXT,
        LONGITUDE TEXT
    );
    """
    conn = get_conn()
    with conn.cursor() as cur:
        cur.execute(sql)
        conn.commit()
    conn.close()


# 2. Load CSV into raw table

def ingest_raw_csv() -> None:
    """
    Load crashes CSV into PostgreSQL in chunks.
    """
    conn = get_conn()
    cur = conn.cursor()

    # Deterministic behavior
    cur.execute(f"TRUNCATE {RAW_TABLE};")
    conn.commit()

    print("[crashes][ingest] loading raw CSV")

    for i, chunk in enumerate(
        pd.read_csv(CRASHES_CSV_PATH, chunksize=CSV_CHUNK_SIZE),
        start=1,
    ):
        chunk = chunk.where(pd.notna(chunk), None)

        records = [
            (
                row["CRASH_RECORD_ID"],
                row["CRASH_DATE"],
                row["POSTED_SPEED_LIMIT"],
                row["WEATHER_CONDITION"],
                row["LIGHTING_CONDITION"],
                row["FIRST_CRASH_TYPE"],
                row["CRASH_TYPE"],
                row["NUM_UNITS"],
                row["INJURIES_TOTAL"],
                row["INJURIES_FATAL"],
                row["CRASH_HOUR"],
                row["CRASH_DAY_OF_WEEK"],
                row["LATITUDE"],
                row["LONGITUDE"],
            )
            for _, row in chunk.iterrows()
        ]

        insert_sql = f"""
        INSERT INTO {RAW_TABLE} (
            CRASH_RECORD_ID,
            CRASH_DATE,
            POSTED_SPEED_LIMIT,
            WEATHER_CONDITION,
            LIGHTING_CONDITION,
            FIRST_CRASH_TYPE,
            CRASH_TYPE,
            NUM_UNITS,
            INJURIES_TOTAL,
            INJURIES_FATAL,
            CRASH_HOUR,
            CRASH_DAY_OF_WEEK,
            LATITUDE,
            LONGITUDE
        ) VALUES %s
        """

        execute_values(cur, insert_sql, records, page_size=10000)
        conn.commit()
        print(f"[crashes][ingest] chunk {i} rows={len(records)}")

    cur.close()
    conn.close()


# 3. Run ingestion

def run() -> None:
    """
    Execute crashes ingestion pipeline.
    """
    print("[crashes] ensuring raw table...")
    ensure_raw_table()

    print("[crashes] ingesting raw CSV...")
    ingest_raw_csv()

    print("[crashes] ingestion completed")


if __name__ == "__main__":
    run()
