from __future__ import annotations

from datetime import datetime, timezone
from typing import Iterable

import pymongo
from pymongo.collection import Collection
from pymongo.database import Database

from dwh.dal.base import WarehouseRepository
from dwh.database import DATA_SOURCES, get_db
from dwh.domain.data_source import DataSource


class DataSourceRepository(WarehouseRepository[DataSource, str]):
    def __init__(self, db: Database | None = None) -> None:
        if db is None:
            db = get_db()
        self._col: Collection = db[DATA_SOURCES]

    def save(self, entity: DataSource) -> DataSource:
        if entity.system_time is None:
            entity.system_time = datetime.now(timezone.utc)
        self._col.insert_one(entity.to_document())
        return entity

    def delete(self, entity: DataSource) -> None:
        self.delete_by_id(entity.data_source_id)

    def delete_by_id(self, data_source_id: str) -> None:
        latest = self.find_latest(data_source_id)
        marker = DataSource(
            data_source_id=data_source_id,
            name=latest.name if latest else None,
            description=latest.description if latest else None,
            api_endpoint=latest.api_endpoint if latest else None,
            attribute_names=list(latest.attribute_names) if latest else [],
            attributes=dict(latest.attributes) if latest else {},
            is_deleted=True,
            system_time=datetime.now(timezone.utc),
        )
        self.save(marker)

    def delete_all(self, partition_key: str) -> None:
        self.delete_by_id(partition_key)

    def find_latest(self, partition_key: str) -> DataSource | None:
        doc = self._col.find_one(
            {"data_source_id": partition_key},
            sort=[("system_time", pymongo.DESCENDING), ("_id", pymongo.DESCENDING)],
        )
        return DataSource.from_document(doc) if doc else None

    def find_all(self, partition_key: str) -> Iterable[DataSource]:
        cursor = self._col.find({"data_source_id": partition_key}).sort(
            [("system_time", pymongo.DESCENDING), ("_id", pymongo.DESCENDING)]
        )
        return [DataSource.from_document(d) for d in cursor]

    def list_ids(
        self, offset: int = 0, limit: int = 20, include_deleted: bool = False
    ) -> list[str]:
        # [Q3] distinct ids, alphabetical, paginated
        pipeline: list[dict] = [
            {"$sort": {"data_source_id": 1, "system_time": -1, "_id": -1}},
            {"$group": {"_id": "$data_source_id", "is_deleted": {"$first": "$is_deleted"}}},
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

    def register_attributes(self, data_source_id: str, attribute_names: Iterable[str]) -> None:
        # append a new version only if new indicator names appeared
        incoming = set(attribute_names)
        latest = self.find_latest(data_source_id)
        known = set(latest.attribute_names) if latest else set()
        if not incoming - known and latest is not None:
            return
        new_version = DataSource(
            data_source_id=data_source_id,
            name=latest.name if latest else data_source_id,
            description=latest.description if latest else None,
            api_endpoint=latest.api_endpoint if latest else None,
            attribute_names=sorted(known | incoming),
            attributes=dict(latest.attributes) if latest else {},
            is_deleted=False,
            system_time=datetime.now(timezone.utc),
        )
        self.save(new_version)
