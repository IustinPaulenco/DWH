from dwh.ingestion.providers.base import Provider, RawSeries
from dwh.ingestion.providers.coingecko import CoinGeckoProvider
from dwh.ingestion.providers.frankfurter import FrankfurterProvider
from dwh.ingestion.providers.yahoo import YahooFinanceProvider

# registry keyed by provider id
PROVIDERS: dict[str, type[Provider]] = {
    CoinGeckoProvider.provider_id: CoinGeckoProvider,
    FrankfurterProvider.provider_id: FrankfurterProvider,
    YahooFinanceProvider.provider_id: YahooFinanceProvider,
}

__all__ = [
    "Provider",
    "RawSeries",
    "PROVIDERS",
    "CoinGeckoProvider",
    "FrankfurterProvider",
    "YahooFinanceProvider",
]
