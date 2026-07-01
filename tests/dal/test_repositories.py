"""Lab 4 DAL tests: save -> find_latest -> find_all, temporal delete, [Q5]."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

from dwh.dal.asset_repo import AssetRepository
from dwh.dal.data_source_repo import DataSourceRepository
from dwh.dal.time_series_repo import PartitionKey, TimeSeriesRepository
from dwh.domain.asset import Asset
from dwh.domain.data_source import DataSource
from dwh.domain.time_series import TimeSeriesRecord


def _ts(seconds: int) -> datetime:
    return datetime(2025, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=seconds)


# --- Asset repository ------------------------------------------------------


def test_asset_save_find_latest_find_all(db):
    repo = AssetRepository(db)
    repo.save(Asset(asset_id="BTCUSD", description="v1", system_time=_ts(0)))
    repo.save(Asset(asset_id="BTCUSD", description="v2", system_time=_ts(10)))

    latest = repo.find_latest("BTCUSD")
    assert latest is not None
    assert latest.description == "v2"  # newest system_time wins

    all_versions = list(repo.find_all("BTCUSD"))
    assert len(all_versions) == 2
    assert [a.description for a in all_versions] == ["v2", "v1"]  # desc order


def test_asset_temporal_delete_writes_marker(db):
    repo = AssetRepository(db)
    repo.save(Asset(asset_id="ETHUSD", description="live", system_time=_ts(0)))
    repo.delete_by_id("ETHUSD")

    # Original version is untouched (append-only): 2 docs total.
    assert len(list(repo.find_all("ETHUSD"))) == 2
    latest = repo.find_latest("ETHUSD")
    assert latest.is_deleted is True
    # deleted asset disappears from Q1 listing
    assert "ETHUSD" not in repo.list_ids()


def test_asset_list_ids_pagination_alphabetical(db):
    repo = AssetRepository(db)
    for sym in ["ZRXUSD", "BTCUSD", "SOLUSD", "ETHUSD"]:
        repo.save(Asset(asset_id=sym, system_time=_ts(0)))

    page1 = repo.list_ids(offset=0, limit=2)
    assert page1 == ["BTCUSD", "ETHUSD"]  # alphabetical
    page2 = repo.list_ids(offset=2, limit=2)
    assert page2 == ["SOLUSD", "ZRXUSD"]


def test_asset_find_latest_missing_returns_none(db):
    assert AssetRepository(db).find_latest("NOPE") is None


# --- DataSource repository -------------------------------------------------


def test_data_source_versioning_and_attribute_registration(db):
    repo = DataSourceRepository(db)
    repo.save(
        DataSource(
            data_source_id="COINGECKO",
            name="CoinGecko",
            attribute_names=["price"],
            system_time=_ts(0),
        )
    )
    # register new attributes -> appends a version, keeps old
    repo.register_attributes("COINGECKO", ["price", "volume"])
    latest = repo.find_latest("COINGECKO")
    assert latest.attribute_names == ["price", "volume"]
    assert len(list(repo.find_all("COINGECKO"))) == 2

    # registering nothing new is idempotent (no new version)
    repo.register_attributes("COINGECKO", ["volume"])
    assert len(list(repo.find_all("COINGECKO"))) == 2


# --- TimeSeries repository -------------------------------------------------


def test_time_series_save_and_latest(db):
    repo = TimeSeriesRepository(db)
    pk = PartitionKey("BTCUSD", "COINGECKO")
    repo.save(TimeSeriesRecord("BTCUSD", "COINGECKO", date(2018, 1, 5), {"close": 1}, system_time=_ts(0)))
    repo.save(TimeSeriesRecord("BTCUSD", "COINGECKO", date(2018, 1, 6), {"close": 2}, system_time=_ts(0)))

    latest = repo.find_latest(pk)
    assert latest.business_date == date(2018, 1, 6)


def test_time_series_q5_latest_version_per_business_date(db):
    """[Q5] within a range: newest system_time per business_date, newest first."""
    repo = TimeSeriesRepository(db)
    # two versions for 2018-01-05; the later system_time must win
    repo.save(TimeSeriesRecord("BTCUSD", "CG", date(2018, 1, 5), {"close": 10}, system_time=_ts(0)))
    repo.save(TimeSeriesRecord("BTCUSD", "CG", date(2018, 1, 5), {"close": 99}, system_time=_ts(100)))
    repo.save(TimeSeriesRecord("BTCUSD", "CG", date(2018, 1, 6), {"close": 20}, system_time=_ts(0)))
    # out of range (end is exclusive)
    repo.save(TimeSeriesRecord("BTCUSD", "CG", date(2018, 2, 1), {"close": 30}, system_time=_ts(0)))

    records = list(
        repo.find_range("BTCUSD", "CG", date(2018, 1, 1), date(2018, 2, 1))
    )
    assert [r.business_date for r in records] == [date(2018, 1, 6), date(2018, 1, 5)]
    # latest version for 2018-01-05 is the close=99 one
    by_date = {r.business_date: r.values["close"] for r in records}
    assert by_date[date(2018, 1, 5)] == 99


def test_time_series_temporal_delete_marker_hidden_from_range(db):
    repo = TimeSeriesRepository(db)
    repo.save(TimeSeriesRecord("BTCUSD", "CG", date(2018, 1, 5), {"close": 10}, system_time=_ts(0)))
    # a later deletion marker for the same business date
    repo.save(
        TimeSeriesRecord("BTCUSD", "CG", date(2018, 1, 5), {}, deleted=True, system_time=_ts(100))
    )
    records = list(repo.find_range("BTCUSD", "CG", date(2018, 1, 1), date(2018, 2, 1)))
    assert records == []  # latest version is a deletion -> excluded


def test_time_series_upsert_is_idempotent(db):
    repo = TimeSeriesRepository(db)
    recs = [
        TimeSeriesRecord("BTCUSD", "CG", date(2018, 1, 5), {"close": 10}, system_time=_ts(0)),
        TimeSeriesRecord("BTCUSD", "CG", date(2018, 1, 6), {"close": 20}, system_time=_ts(0)),
    ]
    inserted_first = repo.upsert_many(recs)
    inserted_again = repo.upsert_many(recs)  # re-run identical ingestion
    assert inserted_first == 2
    assert inserted_again == 0  # no duplicates on re-run


def test_time_series_batch_save_many(db):
    repo = TimeSeriesRepository(db)
    n = repo.save_many(
        TimeSeriesRecord("BTCUSD", "CG", date(2018, 1, d), {"close": d}, system_time=_ts(0))
        for d in range(1, 6)
    )
    assert n == 5
