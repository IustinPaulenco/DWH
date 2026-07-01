"""ingest financial time-series from the free public providers.

usage:
  python run_ingest.py                     # ingest the default symbol set
  python run_ingest.py coingecko bitcoin ethereum
  python run_ingest.py yahoo AAPL MSFT
"""

from __future__ import annotations

import logging
import sys

import _bootstrap  # noqa: F401

from dwh.database import get_db, init_schema
from dwh.ingestion.pipeline import IngestionPipeline
from dwh.ingestion.providers import PROVIDERS

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

# free defaults that need no api key
DEFAULTS: dict[str, list[str]] = {
    "COINGECKO": ["bitcoin", "ethereum", "solana"],
    "FRANKFURTER": ["EUR/USD", "GBP/USD"],
    "YAHOO": ["AAPL", "MSFT", "TSLA"],
}


def _make(provider_id: str):
    return PROVIDERS[provider_id]()


def run_default(pipe: IngestionPipeline) -> None:
    for pid, symbols in DEFAULTS.items():
        provider = _make(pid)
        if not provider.available():
            print(f"skip {pid}: no api key")
            continue
        stats = pipe.ingest(provider, symbols)
        _report(pid, stats)


def run_one(pipe: IngestionPipeline, provider_id: str, symbols: list[str]) -> None:
    provider = _make(provider_id)
    if not provider.available():
        sys.exit(f"{provider_id} requires an api key (set it in .env)")
    _report(provider_id, pipe.ingest(provider, symbols))


def _report(pid: str, stats) -> None:
    print(
        f"{pid}: fetched={stats.fetched} stored={stats.stored} "
        f"skipped={stats.skipped} failures={stats.failures}"
    )
    for err in stats.errors:
        print(f"  ! {err}")


def main() -> None:
    init_schema(get_db())
    pipe = IngestionPipeline()

    args = sys.argv[1:]
    if not args:
        run_default(pipe)
        return

    provider_id = args[0].upper()
    if provider_id not in PROVIDERS:
        sys.exit(f"unknown provider {provider_id}; choose from {', '.join(PROVIDERS)}")
    symbols = args[1:]
    if not symbols:
        sys.exit("provide at least one symbol")
    run_one(pipe, provider_id, symbols)


if __name__ == "__main__":
    main()
