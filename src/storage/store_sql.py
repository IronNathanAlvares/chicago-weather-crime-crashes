"""
PostgreSQL storage utilities.

- Centralizes database connection logic
- Used by ingestion and preprocessing pipelines
- Docker and local compatible
"""

import psycopg2
from psycopg2.extensions import connection

from utils.config import (
    PGHOST,
    PGPORT,
    PGUSER,
    PGPASSWORD,
    PGDATABASE,
)


# =========================================================
# Database connection
# =========================================================

def get_conn() -> connection:
    """
    Create and return a PostgreSQL database connection.

    Returns:
        psycopg2.extensions.connection
    """
    return psycopg2.connect(
        host=PGHOST,
        port=PGPORT,
        user=PGUSER,
        password=PGPASSWORD,
        dbname=PGDATABASE,
    )


# =========================================================
# Utility helpers
# =========================================================

def execute_sql(sql: str) -> None:
    """
    Execute a single SQL statement (DDL or simple DML).
    """
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            conn.commit()
    finally:
        conn.close()
