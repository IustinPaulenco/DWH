from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


@dataclass
class Asset:
    # versioned financial instrument; asset_id is the logical key
    asset_id: str
    symbol: str | None = None
    asset_class: str | None = None
    region: str | None = None
    description: str | None = None
    attributes: dict[str, Any] = field(default_factory=dict)
    is_deleted: bool = False
    system_time: datetime = field(default_factory=_utcnow)

    def to_document(self) -> dict[str, Any]:
        return {
            "asset_id": self.asset_id,
            "symbol": self.symbol,
            "asset_class": self.asset_class,
            "region": self.region,
            "description": self.description,
            "attributes": dict(self.attributes),
            "is_deleted": self.is_deleted,
            "system_time": self.system_time,
        }

    @classmethod
    def from_document(cls, doc: dict[str, Any]) -> "Asset":
        return cls(
            asset_id=doc["asset_id"],
            symbol=doc.get("symbol"),
            asset_class=doc.get("asset_class"),
            region=doc.get("region"),
            description=doc.get("description"),
            attributes=dict(doc.get("attributes") or {}),
            is_deleted=bool(doc.get("is_deleted", False)),
            system_time=doc.get("system_time", _utcnow()),
        )
