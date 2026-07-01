from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Any


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _coerce_date(value: Any) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        return datetime.strptime(value[:10], "%Y-%m-%d").date()
    raise TypeError(f"unsupported business_date value: {value!r}")


@dataclass
class TimeSeriesRecord:
    # bi-temporal, append-only point; values holds heterogeneous indicators
    asset_id: str
    data_source_id: str
    business_date: date
    values: dict[str, Any] = field(default_factory=dict)
    provenance: dict[str, Any] = field(default_factory=dict)
    deleted: bool = False
    system_time: datetime = field(default_factory=_utcnow)

    def __post_init__(self) -> None:
        self.business_date = _coerce_date(self.business_date)

    @property
    def business_year(self) -> int:
        return self.business_date.year

    def to_document(self) -> dict[str, Any]:
        bdate_dt = datetime(
            self.business_date.year,
            self.business_date.month,
            self.business_date.day,
            tzinfo=timezone.utc,
        )
        return {
            "asset_id": self.asset_id,
            "data_source_id": self.data_source_id,
            "business_date": bdate_dt,
            "business_year": self.business_year,
            "values": dict(self.values),
            "provenance": dict(self.provenance),
            "deleted": self.deleted,
            "system_time": self.system_time,
        }

    @classmethod
    def from_document(cls, doc: dict[str, Any]) -> "TimeSeriesRecord":
        return cls(
            asset_id=doc["asset_id"],
            data_source_id=doc["data_source_id"],
            business_date=_coerce_date(doc["business_date"]),
            values=dict(doc.get("values") or {}),
            provenance=dict(doc.get("provenance") or {}),
            deleted=bool(doc.get("deleted", False)),
            system_time=doc.get("system_time", _utcnow()),
        )
