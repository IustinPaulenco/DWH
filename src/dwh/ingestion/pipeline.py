from __future__ import annotations

import logging
from dataclasses import dataclass, field

from dwh.dal.asset_repo import AssetRepository
from dwh.dal.data_source_repo import DataSourceRepository
from dwh.dal.time_series_repo import TimeSeriesRepository
from dwh.ingestion import transformer
from dwh.ingestion.providers.base import Provider

log = logging.getLogger("dwh.ingest")


@dataclass
class IngestionStats:
    fetched: int = 0
    transformed: int = 0
    stored: int = 0
    skipped: int = 0
    failures: int = 0
    errors: list[str] = field(default_factory=list)

    def merge(self, other: "IngestionStats") -> None:
        self.fetched += other.fetched
        self.transformed += other.transformed
        self.stored += other.stored
        self.skipped += other.skipped
        self.failures += other.failures
        self.errors += other.errors


class IngestionPipeline:
    # extract -> transform -> load, with provenance, idempotency and stats
    def __init__(
        self,
        asset_repo: AssetRepository | None = None,
        source_repo: DataSourceRepository | None = None,
        ts_repo: TimeSeriesRepository | None = None,
    ) -> None:
        self.assets = asset_repo or AssetRepository()
        self.sources = source_repo or DataSourceRepository()
        self.ts = ts_repo or TimeSeriesRepository()

    def ingest_symbol(self, provider: Provider, symbol: str, **fetch_kwargs) -> IngestionStats:
        stats = IngestionStats()
        try:
            series = provider.fetch(symbol, **fetch_kwargs)
        except Exception as exc:  # partial failure: record and continue
            stats.failures += 1
            stats.errors.append(f"{provider.provider_id}:{symbol} fetch failed: {exc}")
            log.warning("fetch failed for %s/%s: %s", provider.provider_id, symbol, exc)
            return stats

        stats.fetched = len(series.points)
        if not series.points:
            stats.skipped += 1
            return stats

        records = transformer.to_records(series)
        stats.transformed = len(records)

        # create-if-missing metadata, then register discovered attributes
        self._ensure_asset(series)
        self.sources.register_attributes(series.provider_id, series.attribute_names)
        if self.sources.find_latest(series.provider_id) is None:
            self.sources.save(
                transformer.to_data_source(series, provider.name, provider.api_endpoint)
            )

        stats.stored = self.ts.upsert_many(records)
        stats.skipped += stats.transformed - stats.stored
        log.info(
            "%s/%s: fetched=%d stored=%d skipped=%d",
            provider.provider_id, symbol, stats.fetched, stats.stored, stats.skipped,
        )
        return stats

    def ingest(self, provider: Provider, symbols: list[str], **fetch_kwargs) -> IngestionStats:
        total = IngestionStats()
        for sym in symbols:
            total.merge(self.ingest_symbol(provider, sym, **fetch_kwargs))
        return total

    def _ensure_asset(self, series) -> None:
        # idempotent: only create the asset if it does not exist yet
        asset = transformer.to_asset(series)
        if self.assets.find_latest(asset.asset_id) is None:
            self.assets.save(asset)
