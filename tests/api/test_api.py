"""Lab 6 REST API tests: Q1-Q5, pagination, temporal latest-version reads."""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone

import pytest

from dwh.api.app import create_app
from dwh.dal.asset_repo import AssetRepository
from dwh.dal.data_source_repo import DataSourceRepository
from dwh.dal.time_series_repo import TimeSeriesRepository
from dwh.domain.asset import Asset
from dwh.domain.data_source import DataSource
from dwh.domain.time_series import TimeSeriesRecord


def _ts(s: int) -> datetime:
    return datetime(2025, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=s)


@pytest.fixture
def client(db):
    AssetRepository(db).save(Asset("FAKE/BTC", symbol="BTC", asset_class="crypto", system_time=_ts(0)))
    AssetRepository(db).save(Asset("FAKE/ETH", symbol="ETH", asset_class="crypto", system_time=_ts(0)))
    DataSourceRepository(db).save(DataSource("FAKE", name="Fake", attribute_names=["close"], system_time=_ts(0)))

    ts = TimeSeriesRepository(db)
    ts.save(TimeSeriesRecord("FAKE/BTC", "FAKE", date(2024, 1, 5), {"close": 10}, system_time=_ts(0)))
    ts.save(TimeSeriesRecord("FAKE/BTC", "FAKE", date(2024, 1, 5), {"close": 99}, system_time=_ts(100)))
    ts.save(TimeSeriesRecord("FAKE/BTC", "FAKE", date(2024, 1, 6), {"close": 20}, system_time=_ts(0)))

    return create_app(db).test_client()


def test_q1_list_assets(client):
    r = client.get("/api/v1/assets")
    assert r.status_code == 200
    assert r.get_json() == ["FAKE/BTC", "FAKE/ETH"]


def test_q1_pagination(client):
    assert client.get("/api/v1/assets?offset=0&limit=1").get_json() == ["FAKE/BTC"]
    assert client.get("/api/v1/assets?offset=1&limit=1").get_json() == ["FAKE/ETH"]


def test_q2_asset_detail(client):
    r = client.get("/api/v1/assets/FAKE/BTC")
    assert r.status_code == 200
    body = r.get_json()
    assert body[0]["id"] == "FAKE/BTC"
    assert body[0]["assetClass"] == "crypto"


def test_q2_missing_asset_404(client):
    assert client.get("/api/v1/assets/NOPE").status_code == 404


def test_q3_list_data_sources(client):
    assert client.get("/api/v1/data-sources").get_json() == ["FAKE"]


def test_q4_data_source_detail(client):
    body = client.get("/api/v1/data-sources/FAKE").get_json()
    assert body[0]["attributeNames"] == ["close"]


def test_q5_time_series_latest_version(client):
    r = client.get(
        "/api/v1/data?assetId=FAKE/BTC&dataSourceId=FAKE"
        "&startBusinessDate=2024-01-01&endBusinessDate=2024-02-01&includeAttributes=true"
    )
    assert r.status_code == 200
    body = r.get_json()
    records = body["data"]["records"]
    # newest business date first
    assert records[0]["businessDate"] == "2024-01-06"
    # latest version for 2024-01-05 wins (close=99 not 10)
    jan5 = [rec for rec in records if rec["businessDate"] == "2024-01-05"][0]
    assert jan5["values"][0]["close"] == 99
    assert body["attributes"] == ["close"]


def test_q5_requires_params(client):
    assert client.get("/api/v1/data?assetId=FAKE/BTC").status_code == 400


def test_q5_end_date_exclusive(client):
    r = client.get(
        "/api/v1/data?assetId=FAKE/BTC&dataSourceId=FAKE"
        "&startBusinessDate=2024-01-01&endBusinessDate=2024-01-06"
    )
    dates = [rec["businessDate"] for rec in r.get_json()["data"]["records"]]
    assert dates == ["2024-01-05"]  # 2024-01-06 excluded


def test_q5_streaming_ndjson(client):
    r = client.get(
        "/api/v1/data?assetId=FAKE/BTC&dataSourceId=FAKE"
        "&startBusinessDate=2024-01-01&endBusinessDate=2024-02-01&stream=true"
    )
    assert r.mimetype == "application/x-ndjson"
    lines = [json.loads(x) for x in r.get_data(as_text=True).splitlines()]
    assert [l["businessDate"] for l in lines] == ["2024-01-06", "2024-01-05"]


def test_health(client):
    # ping hits the real client; just assert the route exists and responds
    r = client.get("/health")
    assert r.status_code in (200, 503)
