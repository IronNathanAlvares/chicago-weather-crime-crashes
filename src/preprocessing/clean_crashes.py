"""
Crashes preprocessing pipeline.

- Transforms crashes_raw into crashes_clean
- Aggregates daily statistics into crashes_daily
- Uses PostgreSQL as the processing engine
"""

import pandas as pd

from storage.store_sql import get_conn


RAW_TABLE = "crashes_raw"
CLEAN_TABLE = "crashes_clean"
DAILY_TABLE = "crashes_daily"



# 1. Ensure clean & daily tables


def ensure_tables() -> None:
    """Recreate clean and daily tables with wide numeric types to avoid overflow."""
    conn = get_conn()
    with conn.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS {CLEAN_TABLE};")
        cur.execute(f"DROP TABLE IF EXISTS {DAILY_TABLE};")

        cur.execute(
            f"""
            CREATE TABLE {CLEAN_TABLE} (
                crash_record_id TEXT PRIMARY KEY,
                crash_date DATE,
                crash_datetime TIMESTAMP,
                posted_speed_limit INTEGER,
                weather_condition TEXT,
                lighting_condition TEXT,
                crash_type TEXT,
                num_units BIGINT,
                injuries_total BIGINT,
                injuries_fatal BIGINT,
                crash_hour SMALLINT,
                crash_day_of_week SMALLINT,
                latitude DOUBLE PRECISION,
                longitude DOUBLE PRECISION
            );
            """
        )

        cur.execute(
            f"""
            CREATE TABLE {DAILY_TABLE} (
                crash_date DATE PRIMARY KEY,
                crash_total BIGINT,
                injuries_total BIGINT,
                injuries_fatal BIGINT
            );
            """
        )
        conn.commit()
    conn.close()


# 2. Clean raw → clean table

def clean_raw() -> None:
    """
    Transform crashes_raw into crashes_clean in chunks (50k rows at a time).
    """
    conn = get_conn()

    # Deterministic behavior: truncate the clean table
    with conn.cursor() as cur:
        cur.execute(f"TRUNCATE {CLEAN_TABLE};")
        conn.commit()

    print("[crashes][clean] processing raw data in chunks")

    from psycopg2.extras import execute_values

    chunk_size = 50000
    offset = 0
    total_inserted = 0

    while True:
        # Fetch one chunk from raw table
        query = f"SELECT * FROM {RAW_TABLE} ORDER BY CRASH_RECORD_ID LIMIT {chunk_size} OFFSET {offset};"
        df = pd.read_sql(query, conn)

        if df.empty:
            break

        # Parse datetime
        df["crash_datetime"] = pd.to_datetime(
            df["crash_date"], errors="coerce"
        )
        df = df.dropna(subset=["crash_datetime", "crash_record_id"])
        df["crash_date_parsed"] = df["crash_datetime"].dt.date

        # Numeric conversions
        num_cols = [
            "posted_speed_limit",
            "num_units",
            "injuries_total",
            "injuries_fatal",
            "crash_hour",
            "crash_day_of_week",
        ]
        for col in num_cols:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0).astype(int)

        # Coordinates
        for col in ["latitude", "longitude"]:
            df[col] = pd.to_numeric(df[col], errors="coerce")

        clean_df = df[
            [
                "crash_record_id",
                "crash_date_parsed",
                "crash_datetime",
                "posted_speed_limit",
                "weather_condition",
                "lighting_condition",
                "crash_type",
                "num_units",
                "injuries_total",
                "injuries_fatal",
                "crash_hour",
                "crash_day_of_week",
                "latitude",
                "longitude",
            ]
        ].copy()

        clean_df.columns = [
            "crash_record_id",
            "crash_date",
            "crash_datetime",
            "posted_speed_limit",
            "weather_condition",
            "lighting_condition",
            "crash_type",
            "num_units",
            "injuries_total",
            "injuries_fatal",
            "crash_hour",
            "crash_day_of_week",
            "latitude",
            "longitude",
        ]

        if not clean_df.empty:
            # Create a fresh cursor for this chunk's insert operation
            with conn.cursor() as cur:
                records = [tuple(row) for row in clean_df.itertuples(index=False)]
                insert_sql = f"""
                    INSERT INTO {CLEAN_TABLE} VALUES %s
                    ON CONFLICT (crash_record_id) DO NOTHING
                """
                execute_values(cur, insert_sql, records, page_size=10000)
            conn.commit()
            total_inserted += len(clean_df)
            print(f"[crashes][clean] chunk at offset {offset}: {len(clean_df)} rows inserted (total: {total_inserted})")

        offset += chunk_size

    print(f"[crashes][clean] completed: {total_inserted} rows in {CLEAN_TABLE}")
    conn.close()


# 3. Aggregate daily statistics

def aggregate_daily() -> None:
    """
    Aggregate crashes_clean into crashes_daily.
    """
    conn = get_conn()
    cur = conn.cursor()

    # Deterministic behavior
    cur.execute(f"TRUNCATE {DAILY_TABLE};")

    cur.execute(
        f"""
        INSERT INTO {DAILY_TABLE} (
            crash_date,
            crash_total,
            injuries_total,
            injuries_fatal
        )
        SELECT
            crash_date,
            COUNT(*) AS crash_total,
            SUM(injuries_total) AS injuries_total,
            SUM(injuries_fatal) AS injuries_fatal
        FROM {CLEAN_TABLE}
        GROUP BY crash_date
        ORDER BY crash_date;
        """
    )

    conn.commit()
    cur.close()
    conn.close()

    print("[crashes][daily] aggregation completed")


# 4. Run preprocessing

def run() -> None:
    """
    Execute crashes preprocessing pipeline.
    """
    print("[crashes] ensuring tables...")
    ensure_tables()

    print("[crashes] cleaning raw data...")
    clean_raw()

    print("[crashes] aggregating daily data...")
    aggregate_daily()

    print("[crashes] preprocessing completed")


if __name__ == "__main__":
    run()
