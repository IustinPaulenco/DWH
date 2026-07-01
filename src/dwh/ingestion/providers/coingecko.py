from __future__ import annotations

from datetime import datetime, timezone

from dwh.ingestion.providers.base import Provider, RawPoint, RawSeries

# coingecko: free crypto market data, no key. symbol = coin id, e.g. "bitcoin"


class CoinGeckoProvider(Provider):
    provider_id = "COINGECKO"
    name = "CoinGecko"
    api_endpoint = "https://api.coingecko.com/api/v3"
    requires_key = False

    def fetch(self, symbol: str, vs_currency: str = "usd", days: int = 365) -> RawSeries:
        coin = symbol.lower()
        url = f"{self.api_endpoint}/coins/{coin}/market_chart"
        params = {"vs_currency": vs_currency, "days": days, "interval": "daily"}
        payload = self._get(url, params)

        # daily arrays of [ms_timestamp, value]; merge on date
        by_date: dict = {}
        for key, field_name in (("prices", "price"), ("total_volumes", "volume"), ("market_caps", "market_cap")):
            for ts, value in payload.get(key, []) or []:
                d = datetime.fromtimestamp(ts / 1000, tz=timezone.utc).date()
                by_date.setdefault(d, {})[field_name] = float(value)

        points = [RawPoint(d, vals) for d, vals in sorted(by_date.items())]
        return RawSeries(
            provider_id=self.provider_id,
            symbol=symbol,
            asset_class="crypto",
            points=points,
            asset_meta={"coin_id": coin, "vs_currency": vs_currency},
            provenance={"provider": self.name, "endpoint": url, "params": params},
        )
