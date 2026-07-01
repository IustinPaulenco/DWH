from __future__ import annotations

from datetime import datetime, timezone
from typing import Iterable

import pymongo
from pymongo.collection import Collection
from pymongo.database import Database

from dwh.dal.base import WarehouseRepository
from dwh.database import ASSETS, get_db
from dwh.domain.asset import Asset


class AssetRepository(WarehouseRepository[Asset, str]):
    def __init__(self, db: Database | None = None) -> None:
        if db is None:
            db = get_db()
        self._col: Collection = db[ASSETS]

    def save(self, entity: Asset) -> Asset:
        if entity.system_time is None:
            entity.system_time = datetime.now(timezone.utc)
        self._col.insert_one(entity.to_document())
        return entity

    def delete(self, entity: Asset) -> None:
        self.delete_by_id(entity.asset_id)

    def delete_by_id(self, asset_id: str) -> None:
        # temporal delete: append a deletion marker
        latest = self.find_latest(asset_id)
        marker = Asset(
            asset_id=asset_id,
            symbol=latest.symbol if latest else None,
            asset_class=latest.asset_class if latest else None,
            region=latest.region if latest else None,
            description=latest.description if latest else None,
            attributes=dict(latest.attributes) if latest else {},
            is_deleted=True,
            system_time=datetime.now(timezone.utc),
        )
        self.save(marker)

    def delete_all(self, partition_key: str) -> None:
        self.delete_by_id(partition_key)

    def find_latest(self, partition_key: str) -> Asset | None:
        doc = self._col.find_one(
            {"asset_id": partition_key},
            sort=[("system_time", pymongo.DESCENDING), ("_id", pymongo.DESCENDING)],
        )
        return Asset.from_document(doc) if doc else None

    def find_all(self, partition_key: str) -> Iterable[Asset]:
        cursor = self._col.find({"asset_id": partition_key}).sort(
            [("system_time", pymongo.DESCENDING), ("_id", pymongo.DESCENDING)]
        )
        return [Asset.from_document(d) for d in cursor]

    def list_ids(
        self, offset: int = 0, limit: int = 20, include_deleted: bool = False
    ) -> list[str]:
        # [Q1] distinct ids, alphabetical, paginated in the database
        pipeline: list[dict] = [
            {"$sort": {"asset_id": 1, "system_time": -1, "_id": -1}},
            {"$group": {"_id": "$asset_id", "is_deleted": {"$first": "$is_deleted"}}},
        ]
        if not include_deleted:
            pipeline.append({"$match": {"is_deleted": {"$ne": True}}})
        pipeline += [
            {"$sort": {"_id": 1}},
            {"$skip": max(0, offset)},
            {"$limit": max(0, limit)},
            {"$project": {"_id": 1}},
        ]
        return [row["_id"] for row in self._col.aggregate(pipeline)]
