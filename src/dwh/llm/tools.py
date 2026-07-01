from __future__ import annotations

from datetime import date
from typing import Any

from dwh.api.service import WarehouseService

# plain-python warehouse capabilities, shared by the mcp server and the
# ollama assistant so both expose the exact same grounded tools


_service_override: WarehouseService | None = None


def set_service(service: WarehouseService | None) -> None:
    # test hook: point the tools at a specific service/db
    global _service_override
    _service_override = service


def _service() -> WarehouseService:
    return _service_override or WarehouseService()


def list_assets(offset: int = 0, limit: int = 20) -> list[str]:
    """list available financial asset ids."""
    return _service().list_asset_ids(offset, limit)


def get_asset(asset_id: str) -> dict[str, Any]:
    """get the latest details of one asset by id."""
    latest = _service().asset_latest(asset_id)
    return latest or {"error": f"asset {asset_id} not found"}


def list_data_sources(offset: int = 0, limit: int = 20) -> list[str]:
    """list available data source (provider) ids."""
    return _service().list_data_source_ids(offset, limit)


def get_data_source(data_source_id: str) -> dict[str, Any]:
    """get the latest details of one data source by id."""
    versions = _service().data_source_detail(data_source_id)
    return versions[0] if versions else {"error": f"data source {data_source_id} not found"}


def fetch_time_series(
    asset_id: str, data_source_id: str, start_date: str, end_date: str
) -> dict[str, Any]:
    """fetch time-series records for an asset+source in [start_date, end_date)."""
    svc = _service()
    return svc.time_series(
        asset_id, data_source_id, date.fromisoformat(start_date), date.fromisoformat(end_date), True
    )


def summarize_trends(asset_id: str, data_source_id: str, start_date: str, end_date: str) -> dict[str, Any]:
    """summarize price trend (first/last/min/max/change%) over a period."""
    prices = _price_series(asset_id, data_source_id, start_date, end_date)
    if not prices:
        return {"error": "no data in range"}
    first, last = prices[0], prices[-1]
    change = (last - first) / first * 100 if first else 0.0
    return {
        "assetId": asset_id,
        "dataSourceId": data_source_id,
        "points": len(prices),
        "first": first,
        "last": last,
        "min": min(prices),
        "max": max(prices),
        "changePercent": round(change, 2),
        "direction": "up" if change > 0 else "down" if change < 0 else "flat",
    }


def compare_assets(
    asset_id_a: str, asset_id_b: str, data_source_id: str, start_date: str, end_date: str
) -> dict[str, Any]:
    """compare the trend of two assets over the same period."""
    a = summarize_trends(asset_id_a, data_source_id, start_date, end_date)
    b = summarize_trends(asset_id_b, data_source_id, start_date, end_date)
    return {"a": a, "b": b}


def _price_series(asset_id: str, data_source_id: str, start_date: str, end_date: str) -> list[float]:
    svc = _service()
    result = svc.time_series(
        asset_id, data_source_id, date.fromisoformat(start_date), date.fromisoformat(end_date), False
    )
    records = result["data"]["records"]
    records = list(reversed(records))  # oldest first
    prices: list[float] = []
    for rec in records:
        values = rec["values"][0] if rec["values"] else {}
        for key in ("close", "price", "rate"):
            if key in values:
                prices.append(float(values[key]))
                break
    return prices


# registry consumed by both the mcp server and the ollama client
TOOLS = [
    list_assets,
    get_asset,
    list_data_sources,
    get_data_source,
    fetch_time_series,
    summarize_trends,
    compare_assets,
]
