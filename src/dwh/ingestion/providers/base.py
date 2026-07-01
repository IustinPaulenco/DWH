from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from typing import Any

import requests

HTTP_TIMEOUT = 30


@dataclass
class RawPoint:
    # one extracted point: business date + heterogeneous indicator values
    business_date: date
    values: dict[str, float]


@dataclass
class RawSeries:
    # extract result for one symbol, plus provenance and discovered attributes
    provider_id: str
    symbol: str
    asset_class: str
    points: list[RawPoint] = field(default_factory=list)
    asset_meta: dict[str, Any] = field(default_factory=dict)
    provenance: dict[str, Any] = field(default_factory=dict)

    @property
    def attribute_names(self) -> list[str]:
        names: set[str] = set()
        for p in self.points:
            names.update(p.values)
        return sorted(names)


class Provider:
    # extraction adapter; subclasses implement fetch()
    provider_id: str = ""
    name: str = ""
    api_endpoint: str = ""
    requires_key: bool = False

    def __init__(self, api_key: str | None = None, session: requests.Session | None = None) -> None:
        self.api_key = api_key
        self._session = session or requests.Session()

    def available(self) -> bool:
        return (not self.requires_key) or bool(self.api_key)

    def _get(self, url: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        resp = self._session.get(url, params=params, timeout=HTTP_TIMEOUT)
        resp.raise_for_status()
        return resp.json()

    def fetch(self, symbol: str) -> RawSeries:
        raise NotImplementedError
