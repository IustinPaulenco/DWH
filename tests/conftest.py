"""Shared pytest fixtures.

Tests run fully offline: MongoDB is replaced by ``mongomock`` and provider
HTTP calls are mocked. No network, no API keys, no running database required.
"""

from __future__ import annotations

import mongomock
import pytest

from dwh import database


@pytest.fixture
def db():
    """An in-memory Mongo database with the platform's indexes applied."""
    client = mongomock.MongoClient()
    database_ = client["dwh_test"]
    database.init_schema(database_)
    return database_
