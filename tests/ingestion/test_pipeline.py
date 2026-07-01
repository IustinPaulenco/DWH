"""Lab 5 pipeline tests: transform+load, provenance, idempotency, stats."""

from __future__ import annotations

from datetime import date

from dwh.dal.asset_repo import AssetRepository
from dwh.dal.data_source_repo import DataSourceRepository
from dwh.dal.time_series_repo import PartitionKey, TimeSeriesRepository
from dwh.ingestion.pipeline import IngestionPipeline
from dwh.ingestion.providers.base import Provider, RawPoint, RawSeries


class FakeProvider(Provider):
    provider_id = "FAKE"
    name = "Fake"
    api_endpoint = "https://fake.test"
    requires_key = False

    def __init__(self, series: RawSeries):
        super().__init__()
        self._series = series

    def fetch(self, symbol: str, **kwargs) -> RawSeries:
        return self._series


def _series(symbol="BTC", n=3):
    return RawSeries(
        provider_id="FAKE",
        symbol=symbol,
        asset_class="crypto",
        points=[RawPoint(date(2024, 1, d), {"close": float(d)}) for d in range(1, n + 1)],
        asset_meta={"region": "US"},
        provenance={"provider": "Fake", "endpoint": "https://fake.test", "params": {}},
    )


def _pipeline(db):
    return IngestionPipeline(
        AssetRepository(db), DataSourceRepository(db), TimeSeriesRepository(db)
    )


def test_pipeline_loads_asset_source_and_records(db):
    pipe = _pipeline(db)
    stats = pipe.ingest_symbol(FakeProvider(_series()), "BTC")

    assert stats.fetched == 3
    assert stats.stored == 3
    assert stats.failures == 0

    asset = AssetRepository(db).find_latest("FAKE/BTC")
    assert asset is not None and asset.asset_class == "crypto"

    source = DataSourceRepository(db).find_latest("FAKE")
    assert source is not None and source.attribute_names == ["close"]

    recs = list(TimeSeriesRepository(db).find_range("FAKE/BTC", "FAKE", date(2024, 1, 1), date(2024, 2, 1)))
    assert len(recs) == 3
    # provenance is captured on every record
    assert recs[0].provenance["provider"] == "Fake"


def test_pipeline_is_idempotent(db):
    pipe = _pipeline(db)
    s1 = pipe.ingest_symbol(FakeProvider(_series()), "BTC")
    s2 = pipe.ingest_symbol(FakeProvider(_series()), "BTC")  # re-run

    assert s1.stored == 3
    assert s2.stored == 0  # nothing new
    assert s2.skipped == 3
    # asset not duplicated
    assert len(list(AssetRepository(db).find_all("FAKE/BTC"))) == 1


def test_pipeline_new_attributes_bump_source_version(db):
    pipe = _pipeline(db)
    pipe.ingest_symbol(FakeProvider(_series()), "BTC")

    richer = _series()
    richer.points[0].values["volume"] = 10.0
    pipe.ingest_symbol(FakeProvider(richer), "BTC")

    source = DataSourceRepository(db).find_latest("FAKE")
    assert set(source.attribute_names) == {"close", "volume"}
    assert len(list(DataSourceRepository(db).find_all("FAKE"))) >= 2


def test_pipeline_records_failure_without_crashing(db):
    class Boom(Provider):
        provider_id = "BOOM"
        name = "Boom"
        def fetch(self, symbol, **kwargs):
            raise RuntimeError("api down")

    stats = _pipeline(db).ingest_symbol(Boom(), "X")
    assert stats.failures == 1
    assert "api down" in stats.errors[0]


def test_pipeline_empty_series_is_skipped(db):
    stats = _pipeline(db).ingest_symbol(FakeProvider(_series(n=0)), "BTC")
    assert stats.fetched == 0
    assert stats.skipped == 1
