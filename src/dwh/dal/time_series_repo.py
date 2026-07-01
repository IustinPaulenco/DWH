from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Iterable, Iterator, NamedTuple

import pymongo
from pymongo import UpdateOne
from pymongo.collection import Collection
from pymongo.database import Database

from dwh.dal.base import WarehouseRepository
from dwh.database import DATA, get_db
from dwh.domain.time_series import TimeSeriesRecord


class PartitionKey(NamedTuple):
    asset_id: str
    data_source_id: str


def _bdate_dt(d: date) -> datetime:
    return datetime(d.year, d.month, d.day, tzinfo=timezone.utc)


class TimeSeriesRepository(WarehouseRepository[TimeSeriesRecord, PartitionKey]):
    def __init__(self, db: Database | None = None) -> None:
        if db is None:
            db = get_db()
        self._col: Collection = db[DATA]

    def save(self, entity: TimeSeriesRecord) -> TimeSeriesRecord:
        if entity.system_time is None:
            entity.system_time = datetime.now(timezone.utc)
        self._col.insert_one(entity.to_document())
        return entity

    def save_many(self, records: Iterable[TimeSeriesRecord]) -> int:
        # batched insert to cut roundtrips
        docs = []
        now = datetime.now(timezone.utc)
        for r in records:
            if r.system_time is None:
                r.system_time = now
            docs.append(r.to_document())
        if not docs:
            return 0
        return len(self._col.insert_many(docs, ordered=False).inserted_ids)

    def upsert_many(self, records: Iterable[TimeSeriesRecord]) -> int:
        # idempotent load: identical (asset, source, date, values) won't duplicate
        docs = []
        for r in records:
            doc = r.to_document()
            key = {
                "asset_id": doc["asset_id"],
                "data_source_id": doc["data_source_id"],
                "business_date": doc["business_date"],
                "values": doc["values"],
                "deleted": doc["deleted"],
            }
            docs.append((key, doc))
        if not docs:
            return 0
        try:
            ops = [UpdateOne(key, {"$setOnInsert": doc}, upsert=True) for key, doc in docs]
            return self._col.bulk_write(ops, ordered=False).upserted_count
        except TypeError:
            # fallback for bulk builders lacking newer kwargs (e.g. mongomock)
            inserted = 0
            for key, doc in docs:
                if self._col.update_one(key, {"$setOnInsert": doc}, upsert=True).upserted_id:
                    inserted += 1
            return inserted

    def delete(self, entity: TimeSeriesRecord) -> None:
        self.save(
            TimeSeriesRecord(
                asset_id=entity.asset_id,
                data_source_id=entity.data_source_id,
                business_date=entity.business_date,
                values={},
                provenance={"marker": "deletion"},
                deleted=True,
                system_time=datetime.now(timezone.utc),
            )
        )

    def delete_all(self, partition_key: PartitionKey) -> None:
        bdates = self._col.distinct(
            "business_date",
            {"asset_id": partition_key.asset_id, "data_source_id": partition_key.data_source_id},
        )
        now = datetime.now(timezone.utc)
        self.save_many(
            TimeSeriesRecord(
                asset_id=partition_key.asset_id,
                data_source_id=partition_key.data_source_id,
                business_date=bd,
                values={},
                provenance={"marker": "deletion"},
                deleted=True,
                system_time=now,
            )
            for bd in bdates
        )

    def find_latest(self, partition_key: PartitionKey) -> TimeSeriesRecord | None:
        doc = self._col.find_one(
            {"asset_id": partition_key.asset_id, "data_source_id": partition_key.data_source_id},
            sort=[
                ("business_date", pymongo.DESCENDING),
                ("system_time", pymongo.DESCENDING),
                ("_id", pymongo.DESCENDING),
            ],
        )
        return TimeSeriesRecord.from_document(doc) if doc else None

    def find_all(self, partition_key: PartitionKey) -> Iterable[TimeSeriesRecord]:
        cursor = self._col.find(
            {"asset_id": partition_key.asset_id, "data_source_id": partition_key.data_source_id}
        ).sort(
            [
                ("business_date", pymongo.DESCENDING),
                ("system_time", pymongo.DESCENDING),
                ("_id", pymongo.DESCENDING),
            ]
        )
        return [TimeSeriesRecord.from_document(d) for d in cursor]

    def find_range(
        self,
        asset_id: str,
        data_source_id: str,
        start_business_date: date,
        end_business_date: date,
        include_deleted: bool = False,
    ) -> Iterator[TimeSeriesRecord]:
        # [Q5] latest version per business_date in [start, end), newest first; streamed
        pipeline = [
            {
                "$match": {
                    "asset_id": asset_id,
                    "data_source_id": data_source_id,
                    "business_date": {
                        "$gte": _bdate_dt(start_business_date),
                        "$lt": _bdate_dt(end_business_date),
                    },
                }
            },
            {"$sort": {"business_date": -1, "system_time": -1, "_id": -1}},
            {"$group": {"_id": "$business_date", "doc": {"$first": "$$ROOT"}}},
            {"$replaceRoot": {"newRoot": "$doc"}},
            {"$sort": {"business_date": -1}},
        ]
        for doc in self._col.aggregate(pipeline, batchSize=500):
            rec = TimeSeriesRecord.from_document(doc)
            if rec.deleted and not include_deleted:
                continue
            yield rec
