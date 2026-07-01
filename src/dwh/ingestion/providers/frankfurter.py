from __future__ import annotations

from datetime import date, timedelta

from dwh.ingestion.providers.base import Provider, RawPoint, RawSeries

# frankfurter: free fx rates, no key. symbol format "EUR/USD" -> base/quote


class FrankfurterProvider(Provider):
    provider_id = "FRANKFURTER"
    name = "Frankfurter"
    api_endpoint = "https://api.frankfurter.dev/v1"
    requires_key = False

    def fetch(self, symbol: str, days: int = 365) -> RawSeries:
        base, quote = _split_pair(symbol)
        end = date.today()
        start = end - timedelta(days=days)
        url = f"{self.api_endpoint}/{start.isoformat()}..{end.isoformat()}"
        params = {"base": base, "symbols": quote}
        payload = self._get(url, params)

        points = []
        for day_str, rates in (payload.get("rates") or {}).items():
            if quote in rates:
                points.append(
                    RawPoint(date.fromisoformat(day_str), {"rate": float(rates[quote])})
                )
        points.sort(key=lambda p: p.business_date)
        return RawSeries(
            provider_id=self.provider_id,
            symbol=symbol,
            asset_class="fx",
            points=points,
            asset_meta={"base": base, "quote": quote},
            provenance={
                "provider": self.name,
                "endpoint": url,
                "params": params,
            },
        )


def _split_pair(symbol: str) -> tuple[str, str]:
    s = symbol.upper().replace("-", "/")
    if "/" in s:
        base, quote = s.split("/", 1)
    else:
        base, quote = s[:3], s[3:]
    return base, quote
