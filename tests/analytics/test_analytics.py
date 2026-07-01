"""Lab 7 analytics tests: aggregation + regression DataFrame logic.

Runs a real local Spark session (needs JDK 17). Skipped automatically if
Spark can't start, so the rest of the suite stays runnable without a JVM.
"""

from __future__ import annotations

import os

import pytest

pyspark = pytest.importorskip("pyspark")

# point spark at java 17 if provided (system java may be newer)
_JAVA17 = os.environ.get("SPARK_JAVA_HOME")
if _JAVA17:
    os.environ["JAVA_HOME"] = _JAVA17


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    try:
        s = (
            SparkSession.builder.master("local[1]")
            .appName("dwh-test")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )
    except Exception as exc:  # no working jvm
        pytest.skip(f"spark unavailable: {exc}")
    yield s
    s.stop()


def _sample(spark):
    from pyspark.sql import Row

    rows = [
        Row(asset_id="A", data_source_id="S", business_year=2023, deleted=False,
            values=Row(open=1.0, high=2.0, low=0.5, close=1.5)),
        Row(asset_id="A", data_source_id="S", business_year=2023, deleted=False,
            values=Row(open=2.0, high=3.0, low=1.0, close=2.5)),
        Row(asset_id="A", data_source_id="S", business_year=2024, deleted=False,
            values=Row(open=3.0, high=4.0, low=2.0, close=3.5)),
        # deleted row must be excluded from aggregation
        Row(asset_id="A", data_source_id="S", business_year=2024, deleted=True,
            values=Row(open=9.0, high=9.0, low=9.0, close=9.0)),
    ]
    return spark.createDataFrame(rows)


def test_compute_totals_groups_by_year_excluding_deleted(spark):
    from dwh.analytics.aggregate import compute_totals

    result = {(r["business_year"]): r for r in compute_totals(_sample(spark)).collect()}
    assert result[2023]["count"] == 2
    assert result[2023]["min_price"] == 1.5
    assert result[2023]["max_price"] == 2.5
    assert result[2023]["avg_price"] == 2.0
    # 2024 has one non-deleted row (deleted excluded)
    assert result[2024]["count"] == 1


def test_build_features_targets_next_day_price(spark):
    from datetime import date, timedelta

    from pyspark.sql import Row

    from dwh.analytics.regression import build_features

    # price-only series (crypto style): label must be next day's price
    base = date(2024, 1, 1)
    rows = [
        Row(asset_id="A", data_source_id="S", deleted=False,
            business_date=base + timedelta(days=i), values=Row(price=float(i)))
        for i in range(10)
    ]
    feats = {r["business_date"]: r for r in build_features(spark.createDataFrame(rows), "A", "S").collect()}
    # day 3 has lags 2/1/0 available and next-day price 4
    r = feats[date(2024, 1, 4)]
    assert r["price"] == 3.0
    assert r["lag1"] == 2.0
    assert r["label"] == 4.0


def test_train_and_predict_produces_predictions(spark):
    from datetime import date, timedelta

    from pyspark.sql import Row

    from dwh.analytics.regression import build_features, train_and_predict

    base = date(2024, 1, 1)
    rows = [
        Row(asset_id="A", data_source_id="S", deleted=False,
            business_date=base + timedelta(days=i), values=Row(close=float(i) + 0.5))
        for i in range(40)
    ]
    feats = build_features(spark.createDataFrame(rows), "A", "S")
    model, preds = train_and_predict(feats)
    assert {"business_date", "label", "prediction"} <= set(preds.columns)
    assert preds.count() > 0
