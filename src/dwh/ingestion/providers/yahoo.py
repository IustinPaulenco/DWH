from __future__ import annotations

from datetime import datetime, timezone

from dwh.ingestion.providers.base import Provider, RawPoint, RawSeries

# yahoo finance: free daily chart, no key. symbol = ticker, e.g. "AAPL"


class YahooFinanceProvider(Provider):
    provider_id = "YAHOO"
    name = "Yahoo Finance"
    api_endpoint = "https://query1.finance.yahoo.com/v8/finance/chart"
    requires_key = False

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        # yahoo rejects default python-requests user agent
        self._session.headers.setdefault("User-Agent", "Mozilla/5.0 (dwh-ingest)")

    def fetch(self, symbol: str, range_: str = "1y", interval: str = "1d") -> RawSeries:
        url = f"{self.api_endpoint}/{symbol.upper()}"
        params = {"range": range_, "interval": interval}
        payload = self._get(url, params)

        result = (payload.get("chart", {}).get("result") or [None])[0]
        points: list[RawPoint] = []
        meta: dict = {}
        if result:
            meta = result.get("meta", {})
            timestamps = result.get("timestamp") or []
            quote = (result.get("indicators", {}).get("quote") or [{}])[0]
            adjclose = (result.get("indicators", {}).get("adjclose") or [{}])
            adj = adjclose[0].get("adjclose") if adjclose else None
            for i, ts in enumerate(timestamps):
                vals = {}
                for f in ("open", "high", "low", "close", "volume"):
                    v = (quote.get(f) or [None] * len(timestamps))[i]
                    if v is not None:
                        vals[f] = float(v)
                if adj and adj[i] is not None:
                    vals["adj_close"] = float(adj[i])
                if vals:
                    d = datetime.fromtimestamp(ts, tz=timezone.utc).date()
                    points.append(RawPoint(d, vals))

        return RawSeries(
            provider_id=self.provider_id,
            symbol=symbol,
            asset_class="stock",
            points=points,
            asset_meta={"exchange": meta.get("exchangeName"), "currency": meta.get("currency")},
            provenance={"provider": self.name, "endpoint": url, "params": params},
        )
