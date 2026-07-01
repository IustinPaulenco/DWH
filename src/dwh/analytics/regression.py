from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression

from dwh.database import DATA, REGRESSION_RESULTS
from dwh.analytics.session import build_session, read_collection, write_collection

PRICE_FIELDS = ("close", "price", "rate")
LAGS = [1, 2, 3]  # predict next-day price from the last 3 days


def _primary_price(df: DataFrame):
    value_fields = set(df.schema["values"].dataType.fieldNames())
    present = [f"values.{f}" for f in PRICE_FIELDS if f in value_fields]
    if not present:
        raise ValueError("no price-like field (close/price/rate) in this data")
    return F.coalesce(*[F.col(c).cast("double") for c in present])


def build_features(df: DataFrame, asset_id: str, data_source_id: str) -> DataFrame:
    # lag features from the price series; label = next day's price
    rows = df.filter(
        (F.col("asset_id") == asset_id)
        & (F.col("data_source_id") == data_source_id)
        & (F.col("deleted") == False)  # noqa: E712
    ).withColumn("price", _primary_price(df)).select("business_date", "price").dropna()

    w = Window.orderBy("business_date")
    for lag in LAGS:
        rows = rows.withColumn(f"lag{lag}", F.lag("price", lag).over(w))
    rows = rows.withColumn("label", F.lead("price").over(w))
    return rows.dropna()


def _feature_cols() -> list[str]:
    return ["price"] + [f"lag{lag}" for lag in LAGS]


def train_and_predict(features: DataFrame):
    assembler = VectorAssembler(inputCols=_feature_cols(), outputCol="features")
    data = assembler.transform(features)
    train, test = data.randomSplit([0.7, 0.3], seed=42)
    model = LinearRegression(featuresCol="features", labelCol="label", maxIter=10).fit(train)
    predictions = model.transform(test).select("business_date", "price", "label", "prediction")
    return model, predictions


def run(asset_id: str, data_source_id: str) -> None:
    spark = build_session("dwh-regression")
    try:
        features = build_features(read_collection(spark, DATA), asset_id, data_source_id)
        model, predictions = train_and_predict(features)
        tagged = predictions.withColumn("asset_id", F.lit(asset_id)).withColumn(
            "data_source_id", F.lit(data_source_id)
        )
        write_collection(tagged, REGRESSION_RESULTS, mode="append")
        print(f"r2={model.summary.r2:.4f}; wrote {tagged.count()} predictions")
    finally:
        spark.stop()


if __name__ == "__main__":
    import sys

    if len(sys.argv) < 3:
        sys.exit("usage: regression.py <assetId> <dataSourceId>")
    run(sys.argv[1], sys.argv[2])
