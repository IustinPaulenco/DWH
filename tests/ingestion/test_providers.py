"""Lab 5 provider tests: extraction parses to canonical RawSeries (offline)."""

from __future__ import annotations

import re
from datetime import date

import responses

from dwh.ingestion.providers.coingecko import CoinGeckoProvider
from dwh.ingestion.providers.frankfurter import FrankfurterProvider
from dwh.ingestion.providers.yahoo import YahooFinanceProvider


@responses.activate
def test_frankfurter_parses_fx_rates():
    responses.add(
        responses.GET,
        re.compile(r"https://api\.frankfurter\.dev/v1/.*"),
        json={"base": "EUR", "rates": {"2024-01-02": {"USD": 1.1}, "2024-01-03": {"USD": 1.2}}},
    )
    series = FrankfurterProvider().fetch("EUR/USD", days=10)
    assert series.asset_class == "fx"
    assert [p.business_date for p in series.points] == [date(2024, 1, 2), date(2024, 1, 3)]
    assert series.points[0].values == {"rate": 1.1}
    assert series.provenance["provider"] == "Frankfurter"


@responses.activate
def test_coingecko_merges_price_and_volume():
    responses.add(
        responses.GET,
        "https://api.coingecko.com/api/v3/coins/bitcoin/market_chart",
        json={
            "prices": [[1704153600000, 42000.0]],
            "total_volumes": [[1704153600000, 999.0]],
            "market_caps": [[1704153600000, 800.0]],
        },
    )
    series = CoinGeckoProvider().fetch("bitcoin", days=1)
    assert series.asset_class == "crypto"
    assert len(series.points) == 1
    assert series.points[0].values == {"price": 42000.0, "volume": 999.0, "market_cap": 800.0}
    assert series.attribute_names == ["market_cap", "price", "volume"]


@responses.activate
def test_yahoo_parses_ohlcv():
    responses.add(
        responses.GET,
        "https://query1.finance.yahoo.com/v8/finance/chart/AAPL",
        json={
            "chart": {
                "result": [
                    {
                        "meta": {"exchangeName": "NMS", "currency": "USD"},
                        "timestamp": [1704153600],
                        "indicators": {
                            "quote": [{"open": [1.0], "high": [2.0], "low": [0.5], "close": [1.5], "volume": [100]}],
                            "adjclose": [{"adjclose": [1.4]}],
                        },
                    }
                ]
            }
        },
    )
    series = YahooFinanceProvider().fetch("AAPL")
    assert series.asset_class == "stock"
    p = series.points[0]
    assert p.values["close"] == 1.5
    assert p.values["adj_close"] == 1.4


def test_keyless_providers_available():
    assert CoinGeckoProvider().available() is True
    assert FrankfurterProvider().available() is True
    assert YahooFinanceProvider().available() is True
