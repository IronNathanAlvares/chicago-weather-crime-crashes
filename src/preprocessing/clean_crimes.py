"""
Crimes preprocessing pipeline.

- Cleans crimes_raw into crimes_clean
- Aggregates daily statistics into crimes_daily
"""

import pandas as pd
from storage.store_sql import get_conn


RAW_TABLE = "crimes_raw"
CLEAN_TABLE = "crimes_clean"
DAILY_TABLE = "crimes_daily"

# 1. Ensure clean & daily tables

def _find_date_column(df: pd.DataFrame) -> str:
    """Find date column by checking common names."""
    candidates = ["date", "Date", "date_raw", "crime_date", "Crime Date", "datetime", "Datetime"]
    for col in candidates:
        if col in df.columns:
            return col
    raise ValueError(f"Could not find date column. Available columns: {list(df.columns)}")


def ensure_tables() -> None:
    """Recreate clean and daily tables with proper types."""
    conn = get_conn()
    with conn.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS {CLEAN_TABLE};")
        cur.execute(f"DROP TABLE IF EXISTS {DAILY_TABLE};")

        cur.execute(
            f"""
            CREATE TABLE {CLEAN_TABLE} (
                id TEXT PRIMARY KEY,
                crime_datetime TIMESTAMP,
                crime_date DATE,
                primary_type TEXT,
                description TEXT,
                arrest BOOLEAN,
                domestic BOOLEAN,
                ward SMALLINT,
                community_area SMALLINT,
                latitude DOUBLE PRECISION,
                longitude DOUBLE PRECISION,
                year SMALLINT
            );
            """
        )
        cur.execute(
            f"""
            CREATE TABLE {DAILY_TABLE} (
                crime_date DATE PRIMARY KEY,
                total_crimes BIGINT,
                arrests BIGINT,
                domestic_cases BIGINT
            );
            """
        )
        conn.commit()
    conn.close()

# 2. Clean raw → clean table

def clean_raw() -> None:
    """
    Transform crimes_raw into crimes_clean in chunks (50k rows at a time).
    """
    from psycopg2.extras import execute_values

    conn = get_conn()

    # Deterministic behavior: truncate the clean table
    with conn.cursor() as cur:
        cur.execute(f"TRUNCATE {CLEAN_TABLE};")
        conn.commit()

    print("[crimes][clean] processing raw data in chunks")

    chunk_size = 50000
    offset = 0
    total_inserted = 0

    while True:
        # Fetch one chunk from raw table
        query = f"SELECT * FROM {RAW_TABLE} ORDER BY id LIMIT {chunk_size} OFFSET {offset};"
        df = pd.read_sql(query, conn)

        if df.empty:
            break

        # Find and normalize date column
        date_col = _find_date_column(df)
        df["crime_datetime"] = pd.to_datetime(df[date_col], errors="coerce")
        df = df.dropna(subset=["crime_datetime", "id"])
        df["crime_date"] = df["crime_datetime"].dt.date

        # Boolean conversions with explicit None for unmapped values
        df["arrest"] = df["arrest"].astype(str).str.upper().map({"Y": True, "N": False, "TRUE": True, "FALSE": False})
        df["domestic"] = df["domestic"].astype(str).str.upper().map({"Y": True, "N": False, "TRUE": True, "FALSE": False})
        
        # Replace any remaining NaN in boolean columns with None
        df["arrest"] = df["arrest"].where(pd.notna(df["arrest"]), None)
        df["domestic"] = df["domestic"].where(pd.notna(df["domestic"]), None)

        for col in ["ward", "community_area", "year"]:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0).astype(int)

        for col in ["latitude", "longitude"]:
            df[col] = pd.to_numeric(df[col], errors="coerce")

        clean_df = df[
            [
                "id",
                "crime_datetime",
                "crime_date",
                "primary_type",
                "description",
                "arrest",
                "domestic",
                "ward",
                "community_area",
                "latitude",
                "longitude",
                "year",
            ]
        ].copy()

        if not clean_df.empty:
            # Create a fresh cursor for this chunk's insert operation
            with conn.cursor() as cur:
                records = [tuple(row) for row in clean_df.itertuples(index=False)]
                execute_values(
                    cur,
                    f"INSERT INTO {CLEAN_TABLE} VALUES %s ON CONFLICT (id) DO NOTHING",
                    records,
                    page_size=10000,
                )
            conn.commit()
            total_inserted += len(clean_df)
            print(f"[crimes][clean] chunk at offset {offset}: {len(clean_df)} rows inserted (total: {total_inserted})")

        offset += chunk_size

    print(f"[crimes][clean] completed: {total_inserted} rows in {CLEAN_TABLE}")
    conn.close()

# 3. Aggregate daily statistics

def aggregate_daily() -> None:
    conn = get_conn()
    cur = conn.cursor()

    cur.execute(f"TRUNCATE {DAILY_TABLE};")
    cur.execute(
        f"""
        INSERT INTO {DAILY_TABLE}
        SELECT
            crime_date,
            COUNT(*) AS total_crimes,
            COUNT(*) FILTER (WHERE arrest IS TRUE) AS arrests,
            COUNT(*) FILTER (WHERE domestic IS TRUE) AS domestic_cases
        FROM {CLEAN_TABLE}
        GROUP BY crime_date
        ORDER BY crime_date;
        """
    )
    conn.commit()
    cur.close()
    conn.close()

# 4. Run preprocessing

def run() -> None:
    ensure_tables()
    clean_raw()
    aggregate_daily()
    print("[crimes] preprocessing completed")


if __name__ == "__main__":
    run()
