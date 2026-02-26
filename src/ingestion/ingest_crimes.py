"""
Crimes ingestion pipeline.

- Loads Chicago crimes CSV
- Stores raw data into PostgreSQL (crimes_raw)
- Deterministic: truncates table before reload
"""

import pandas as pd
from psycopg2.extras import execute_values

from utils.config import CRIMES_CSV_PATH, CSV_CHUNK_SIZE
from storage.store_sql import get_conn


RAW_TABLE = "crimes_raw"

# 1. Ensure raw table exists

def ensure_raw_table() -> None:
    sql = f"""
    CREATE TABLE IF NOT EXISTS {RAW_TABLE} (
        id TEXT,
        case_number TEXT,
        date TEXT,
        primary_type TEXT,
        description TEXT,
        arrest TEXT,
        domestic TEXT,
        ward TEXT,
        community_area TEXT,
        latitude TEXT,
        longitude TEXT,
        year TEXT
    );
    """
    conn = get_conn()
    with conn.cursor() as cur:
        cur.execute(sql)
        conn.commit()
    conn.close()

# 2. Load CSV into raw table

def ingest_raw_csv() -> None:
    conn = get_conn()
    cur = conn.cursor()

    cur.execute(f"TRUNCATE {RAW_TABLE};")
    conn.commit()

    print("[crimes][ingest] loading raw CSV")

    for i, chunk in enumerate(
        pd.read_csv(CRIMES_CSV_PATH, chunksize=CSV_CHUNK_SIZE),
        start=1,
    ):
        chunk = chunk.where(pd.notna(chunk), None)

        records = [
            (
                row["ID"],
                row["Case Number"],
                row["Date"],
                row["Primary Type"],
                row["Description"],
                row["Arrest"],
                row["Domestic"],
                row["Ward"],
                row["Community Area"],
                row["Latitude"],
                row["Longitude"],
                row["Year"],
            )
            for _, row in chunk.iterrows()
        ]

        insert_sql = f"""
        INSERT INTO {RAW_TABLE} VALUES %s
        """
        execute_values(cur, insert_sql, records, page_size=10000)
        conn.commit()
        print(f"[crimes][ingest] chunk {i} rows={len(records)}")

    cur.close()
    conn.close()

# 3. Run ingestion

def run() -> None:
    ensure_raw_table()
    ingest_raw_csv()
    print("[crimes] ingestion completed")


if __name__ == "__main__":
    run()
