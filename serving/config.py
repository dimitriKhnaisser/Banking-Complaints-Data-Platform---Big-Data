"""MongoDB connection settings, read from the environment or the local .env file."""
import os
from urllib.parse import quote_plus

from dotenv import load_dotenv
from pymongo import MongoClient

load_dotenv()

DEFAULT_DB = "cfpb"
COMPLAINTS = "complaints"
STATS = "complaint_stats_monthly"
LOAD_RUNS = "load_runs"


def mongo_uri():
    """Return MONGO_URI if set; otherwise build one from the Docker Compose credentials."""
    uri = os.getenv("MONGO_URI")
    if uri:
        return uri
    user = os.getenv("MONGO_ROOT_USER")
    password = os.getenv("MONGO_ROOT_PASSWORD")
    host = os.getenv("MONGO_HOST", "localhost")
    port = os.getenv("MONGO_PORT", "27017")
    if user and password:
        return f"mongodb://{quote_plus(user)}:{quote_plus(password)}@{host}:{port}/?authSource=admin"
    return f"mongodb://{host}:{port}/"


def get_client(timeout_ms=5000):
    return MongoClient(mongo_uri(), serverSelectionTimeoutMS=timeout_ms, tz_aware=True)


def get_db(name=None, client=None):
    client = client or get_client()
    return client[name or os.getenv("MONGO_DB", DEFAULT_DB)]
