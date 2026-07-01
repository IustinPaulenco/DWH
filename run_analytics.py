"""run the spark analytics jobs (lab 7).

usage:
  python run_analytics.py aggregate
  python run_analytics.py regression COINGECKO/BITCOIN COINGECKO
"""

from __future__ import annotations

import sys

import _bootstrap  # noqa: F401


def main() -> None:
    args = sys.argv[1:]
    if not args:
        sys.exit("usage: python run_analytics.py aggregate | regression <assetId> <dataSourceId>")

    job = args[0]
    if job == "aggregate":
        from dwh.analytics import aggregate
        aggregate.run()
    elif job == "regression":
        if len(args) < 3:
            sys.exit("usage: python run_analytics.py regression <assetId> <dataSourceId>")
        from dwh.analytics import regression
        regression.run(args[1], args[2])
    else:
        sys.exit(f"unknown job {job}")


if __name__ == "__main__":
    main()
