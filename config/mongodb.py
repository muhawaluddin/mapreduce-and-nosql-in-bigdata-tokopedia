"""
MongoDB Connection Manager
NoSQL Database Handler untuk Tokopedia Big Data Project
"""

from pymongo import MongoClient
from django.conf import settings
import logging

logger = logging.getLogger(__name__)

_client = None
_db = None


def get_client():
    """Singleton MongoDB client."""
    global _client
    if _client is None:
        try:
            _client = MongoClient(
                settings.MONGODB_URI,
                serverSelectionTimeoutMS=5000,
                connectTimeoutMS=5000,
            )
            # Test koneksi
            _client.server_info()
            logger.info("✅ MongoDB terhubung: %s", settings.MONGODB_URI)
        except Exception as e:
            logger.error("❌ Gagal konek MongoDB: %s", str(e))
            raise ConnectionError(
                f"Tidak dapat terhubung ke MongoDB di {settings.MONGODB_URI}. "
                f"Pastikan MongoDB berjalan. Error: {e}"
            )
    return _client


def get_db():
    """Return MongoDB database instance."""
    global _db
    if _db is None:
        _db = get_client()[settings.MONGODB_DB_NAME]
    return _db


def get_collection(name: str):
    """Return a MongoDB collection by key name dari settings."""
    col_name = settings.MONGODB_COLLECTIONS.get(name, name)
    return get_db()[col_name]


def close_connection():
    """Tutup koneksi MongoDB."""
    global _client, _db
    if _client:
        _client.close()
        _client = None
        _db = None
