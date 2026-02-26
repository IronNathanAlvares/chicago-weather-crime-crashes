"""
Global configuration for TeamX_Code project.

- Centralizes all environment variables
- Ensures reproducibility across local / Docker environments
- Used by ingestion, preprocessing, storage, and analysis modules
"""

import os
from pathlib import Path

# =========================================================
# Project root
# =========================================================

# src/utils/config.py -> project root
PROJECT_ROOT = Path(__file__).resolve().parents[2]

# =========================================================
# Data directories
# =========================================================

DATA_DIR = PROJECT_ROOT / "data"
RAW_DATA_DIR = DATA_DIR / "raw"
PROCESSED_DATA_DIR = DATA_DIR / "processed"
SAMPLE_DATA_DIR = DATA_DIR / "sample"

# =========================================================
# PostgreSQL configuration (Docker-compatible)
# =========================================================

PGHOST = os.getenv("PGHOST", "localhost")
PGPORT = int(os.getenv("PGPORT", "5432"))
PGUSER = os.getenv("PGUSER", "postgres")
PGPASSWORD = os.getenv("PGPASSWORD", "postgres")
PGDATABASE = os.getenv("PGDATABASE", "chicago_project")

# =========================================================
# MongoDB configuration
# =========================================================

MONGODB_URI = os.getenv("MONGODB_URI", "mongodb://localhost:27017")
MONGO_DB_NAME = os.getenv("MONGO_DB_NAME", "chicago_project")

# =========================================================
# Dataset paths
# =========================================================

CRASHES_CSV_PATH = os.getenv(
    "CRASHES_CSV_PATH",
    str(RAW_DATA_DIR / "Traffic_Crashes_-_Crashes.csv"),
)

CRIMES_CSV_PATH = os.getenv(
    "CRIMES_CSV_PATH",
    str(RAW_DATA_DIR / "Crimes_-_2001_to_Present.csv"),
)

# Weather data is fetched via API (no local raw file)
WEATHER_API_URL = os.getenv(
    "WEATHER_API_URL",
    "https://data.cityofchicago.org/api/views/k7hf-8y75/rows.json?accessType=DOWNLOAD",
)

# =========================================================
# Processing parameters
# =========================================================

CSV_CHUNK_SIZE = int(os.getenv("CSV_CHUNK_SIZE", "200000"))
CLEAN_CHUNK_SIZE = int(os.getenv("CLEAN_CHUNK_SIZE", "50000"))
