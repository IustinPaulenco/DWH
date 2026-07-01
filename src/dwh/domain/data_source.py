from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


@dataclass
class DataSource:
    # versioned data provider; attribute_names is derived from ingested data
    data_source_id: str
    name: str | None = None
    description: str | None = None
    api_endpoint: str | None = None
    attribute_names: list[str] = field(default_factory=list)
    attributes: dict[str, Any] = field(default_factory=dict)
    is_deleted: bool = False
    system_time: datetime = field(default_factory=_utcnow)

    def to_document(self) -> dict[str, Any]:
        return {
            "data_source_id": self.data_source_id,
            "name": self.name,
            "description": self.description,
            "api_endpoint": self.api_endpoint,
            "attribute_names": sorted(set(self.attribute_names)),
            "attributes": dict(self.attributes),
            "is_deleted": self.is_deleted,
            "system_time": self.system_time,
        }

    @classmethod
    def from_document(cls, doc: dict[str, Any]) -> "DataSource":
        return cls(
            data_source_id=doc["data_source_id"],
            name=doc.get("name"),
            description=doc.get("description"),
            api_endpoint=doc.get("api_endpoint"),
            attribute_names=list(doc.get("attribute_names") or []),
            attributes=dict(doc.get("attributes") or {}),
            is_deleted=bool(doc.get("is_deleted", False)),
            system_time=doc.get("system_time", _utcnow()),
        )
