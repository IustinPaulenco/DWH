from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from dwh.database import DATA, TOTALS
from dwh.analytics.session import build_session, read_collection, write_collection


PRICE_FIELDS = ("close", "price", "rate")


def _price_col(df: DataFrame):
    # pick the first available price-like field (heterogeneous providers)
    value_fields = set(df.schema["values"].dataType.fieldNames())
    present = [f"values.{f}" for f in PRICE_FIELDS if f in value_fields]
    if not present:
        return F.lit(None).cast("double")
    return F.coalesce(*[F.col(c).cast("double") for c in present])


def compute_totals(df: DataFrame) -> DataFrame:
    # use case A: group by (asset, source, year), summarise the price
    non_deleted = df.filter(F.col("deleted") == False)  # noqa: E712
    priced = non_deleted.withColumn("price", _price_col(non_deleted))
    return (
        priced.groupBy("asset_id", "data_source_id", "business_year")
        .agg(
            F.count(F.lit(1)).alias("count"),
            F.min("price").alias("min_price"),
            F.max("price").alias("max_price"),
            F.avg("price").alias("avg_price"),
        )
        .orderBy("asset_id", "business_year")
    )


def run() -> None:
    spark = build_session("dwh-aggregate")
    try:
        totals = compute_totals(read_collection(spark, DATA))
        write_collection(totals, TOTALS, mode="overwrite")
        print(f"wrote {totals.count()} rows to '{TOTALS}'")
    finally:
        spark.stop()


if __name__ == "__main__":
    run()
