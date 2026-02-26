"""
Weather ingestion pipeline.

- Fetches Chicago weather JSON from public API
- Stores raw records into MongoDB (weather_raw)
- Deterministic: clears collection before insert
"""

import requests

from utils.config import WEATHER_API_URL
from storage.store_nosql import get_collection


RAW_COLLECTION = "weather_raw"


# 1. Fetch weather JSON from API

def fetch_weather_json() -> dict:
    """
    Fetch raw weather JSON from the Chicago open data API.
    """
    response = requests.get(WEATHER_API_URL, timeout=30)
    response.raise_for_status()
    return response.json()


# 2. Save raw JSON rows into MongoDB

def save_raw_to_mongo(json_obj: dict) -> None:
    """
    Save raw weather rows into MongoDB.

    Each row is stored as a single document:
        { "raw": [...] }
    """
    rows = json_obj.get("data", [])
    docs = [{"raw": row} for row in rows]

    col = get_collection(RAW_COLLECTION)

    # Deterministic behavior
    col.delete_many({})
    if docs:
        col.insert_many(docs)

    print(f"[weather][raw] inserted {len(docs)} documents")


# 3. Run ingestion

def run() -> None:
    """
    Execute the weather ingestion pipeline.
    """
    print("[weather] fetching API data...")
    json_obj = fetch_weather_json()

    print("[weather] saving raw data to MongoDB...")
    save_raw_to_mongo(json_obj)

    print("[weather] ingestion completed")


if __name__ == "__main__":
    run()
