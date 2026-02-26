"""
MongoDB storage utilities.

- Centralizes MongoDB connection logic
- Used by weather ingestion and preprocessing pipelines
- Docker and local compatible
"""

from pymongo import MongoClient
from pymongo.collection import Collection

from utils.config import MONGODB_URI, MONGO_DB_NAME


# =========================================================
# MongoDB helpers
# =========================================================

def get_client() -> MongoClient:
    """
    Create and return a MongoDB client.
    """
    return MongoClient(MONGODB_URI)


def get_collection(name: str) -> Collection:
    """
    Get a MongoDB collection by name.

    Args:
        name (str): Collection name

    Returns:
        pymongo.collection.Collection
    """
    client = get_client()
    db = client[MONGO_DB_NAME]
    return db[name]
