from __future__ import annotations

from datetime import date, datetime
from typing import Any, Iterator

from pymongo.database import Database

from dwh.dal.asset_repo import AssetRepository
from dwh.dal.data_source_repo import DataSourceRepository
from dwh.dal.time_series_repo import TimeSeriesRepository
from dwh.database import REGRESSION_RESULTS, TOTALS, get_db

# consumption logic shared by the rest api and the mcp server


class WarehouseService:
    def __init__(self, db: Database | None = None) -> None:
        if db is None:
            db = get_db()
        self._db = db
        self.assets = AssetRepository(db)
        self.sources = DataSourceRepository(db)
        self.ts = TimeSeriesRepository(db)

    # [Q1]
    def list_asset_ids(self, offset: int = 0, limit: int = 20) -> list[str]:
        return self.assets.list_ids(offset, limit)

    # [Q2]
    def asset_detail(self, asset_id: str) -> list[dict[str, Any]]:
        return [_asset_doc(a) for a in self.assets.find_all(asset_id)]

    def asset_latest(self, asset_id: str) -> dict[str, Any] | None:
        a = self.assets.find_latest(asset_id)
        return _asset_doc(a) if a else None

    # [Q3]
    def list_data_source_ids(self, offset: int = 0, limit: int = 20) -> list[str]:
        return self.sources.list_ids(offset, limit)

    # [Q4]
    def data_source_detail(self, data_source_id: str) -> list[dict[str, Any]]:
        return [_source_doc(s) for s in self.sources.find_all(data_source_id)]

    # [Q5]
    def time_series(
        self,
        asset_id: str,
        data_source_id: str,
        start: date,
        end: date,
        include_attributes: bool = False,
    ) -> dict[str, Any]:
        records = []
        attrs: set[str] = set()
        for rec in self.ts.find_range(asset_id, data_source_id, start, end):
            attrs.update(rec.values)
            records.append(
                {"businessDate": rec.business_date.isoformat(), "values": [dict(rec.values)]}
            )
        out: dict[str, Any] = {
            "data": {"assetId": asset_id, "datasourceId": data_source_id, "records": records}
        }
        if include_attributes:
            out["attributes"] = sorted(attrs)
        return out

    # --- analytics results (lab 7) ---

    def totals(self) -> list[dict[str, Any]]:
        # yearly aggregation output written by the spark job
        rows = self._db[TOTALS].find({}, {"_id": 0}).sort(
            [("asset_id", 1), ("business_year", 1)]
        )
        return list(rows)

    def regression_results(self, limit: int = 500) -> list[dict[str, Any]]:
        # next-day price predictions written by the spark job
        rows = self._db[REGRESSION_RESULTS].find({}, {"_id": 0}).sort("business_date", 1).limit(limit)
        out = []
        for r in rows:
            r["business_date"] = _iso(r.get("business_date"))
            out.append(r)
        return out

    def stream_time_series(
        self, asset_id: str, data_source_id: str, start: date, end: date
    ) -> Iterator[dict[str, Any]]:
        # ndjson streaming for large ranges
        for rec in self.ts.find_range(asset_id, data_source_id, start, end):
            yield {
                "assetId": rec.asset_id,
                "dataSourceId": rec.data_source_id,
                "businessDate": rec.business_date.isoformat(),
                "values": dict(rec.values),
            }


def _iso(value: Any) -> Any:
    return value.isoformat() if isinstance(value, datetime) else value


def _asset_doc(a) -> dict[str, Any]:
    return {
        "id": a.asset_id,
        "symbol": a.symbol,
        "assetClass": a.asset_class,
        "region": a.region,
        "description": a.description,
        "attributes": a.attributes,
        "isDeleted": a.is_deleted,
        "system_time": _iso(a.system_time),
    }


def _source_doc(s) -> dict[str, Any]:
    return {
        "id": s.data_source_id,
        "name": s.name,
        "description": s.description,
        "apiEndpoint": s.api_endpoint,
        "attributeNames": s.attribute_names,
        "isDeleted": s.is_deleted,
        "system_time": _iso(s.system_time),
    }
