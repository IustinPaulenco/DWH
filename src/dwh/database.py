from __future__ import annotations

from functools import lru_cache

import pymongo
from pymongo import MongoClient
from pymongo.database import Database

from dwh.config import settings

ASSETS = "assets"
DATA_SOURCES = "data_sources"
DATA = "data"
TOTALS = "totals"
REGRESSION_RESULTS = "regression_results"


@lru_cache(maxsize=1)
def get_client() -> MongoClient:
    return MongoClient(settings.mongodb_uri, tz_aware=True)


def get_db(client: MongoClient | None = None) -> Database:
    if client is None:
        client = get_client()
    return client[settings.mongodb_db]


def ping(client: MongoClient | None = None) -> bool:
    if client is None:
        client = get_client()
    client.admin.command("ping")
    return True


def init_schema(db: Database | None = None) -> None:
    # idempotent; safe to run on every startup
    if db is None:
        db = get_db()

    db[ASSETS].create_index(
        [("asset_id", pymongo.ASCENDING), ("system_time", pymongo.DESCENDING)],
        name="asset_latest",
    )
    db[ASSETS].create_index([("asset_id", pymongo.ASCENDING)], name="asset_id")

    db[DATA_SOURCES].create_index(
        [("data_source_id", pymongo.ASCENDING), ("system_time", pymongo.DESCENDING)],
        name="data_source_latest",
    )
    db[DATA_SOURCES].create_index(
        [("data_source_id", pymongo.ASCENDING)], name="data_source_id"
    )

    # serves [Q5] range reads + temporal latest-version selection
    db[DATA].create_index(
        [
            ("asset_id", pymongo.ASCENDING),
            ("data_source_id", pymongo.ASCENDING),
            ("business_date", pymongo.DESCENDING),
            ("system_time", pymongo.DESCENDING),
        ],
        name="data_partition_time",
    )
    db[DATA].create_index(
        [("business_year", pymongo.ASCENDING)], name="data_business_year"
    )
