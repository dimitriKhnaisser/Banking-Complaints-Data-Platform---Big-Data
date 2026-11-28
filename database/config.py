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


def get_s3_client(endpoint=None):
    """S3 client for Silo/MinIO, configured the same way as Parts 1 and 2."""
    import boto3
    from botocore.client import Config

    access_key = os.getenv("MINIO_ROOT_USER")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD")
    if not access_key or not secret_key:
        raise RuntimeError("Set MINIO_ROOT_USER and MINIO_ROOT_PASSWORD in .env to read from Silo")
    return boto3.client(
        "s3", endpoint_url=endpoint or os.getenv("S3_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id=access_key, aws_secret_access_key=secret_key,
        region_name="us-east-1", config=Config(s3={"addressing_style": "path"}),
    )


def s3_bucket(bucket=None):
    return bucket or os.getenv("S3_BUCKET", "raw")


def get_client(timeout_ms=5000):
    return MongoClient(mongo_uri(), serverSelectionTimeoutMS=timeout_ms, tz_aware=True)


def get_db(name=None, client=None):
    client = client or get_client()
    return client[name or os.getenv("MONGO_DB", DEFAULT_DB)]
