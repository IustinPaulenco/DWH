from __future__ import annotations

from dwh.domain.asset import Asset
from dwh.domain.data_source import DataSource
from dwh.domain.time_series import TimeSeriesRecord
from dwh.ingestion.providers.base import RawSeries


def asset_id_for(series: RawSeries) -> str:
    # stable logical id: provider-scoped symbol
    return f"{series.provider_id}/{series.symbol.upper()}"


def to_asset(series: RawSeries) -> Asset:
    return Asset(
        asset_id=asset_id_for(series),
        symbol=series.symbol.upper(),
        asset_class=series.asset_class,
        region=series.asset_meta.get("region"),
        description=series.asset_meta.get("description"),
        attributes=dict(series.asset_meta),
    )


def to_data_source(series: RawSeries, name: str, endpoint: str) -> DataSource:
    return DataSource(
        data_source_id=series.provider_id,
        name=name,
        description=f"Financial data from {name}",
        api_endpoint=endpoint,
        attribute_names=series.attribute_names,
    )


def to_records(series: RawSeries) -> list[TimeSeriesRecord]:
    asset_id = asset_id_for(series)
    return [
        TimeSeriesRecord(
            asset_id=asset_id,
            data_source_id=series.provider_id,
            business_date=p.business_date,
            values=dict(p.values),
            provenance=dict(series.provenance),
        )
        for p in series.points
    ]
