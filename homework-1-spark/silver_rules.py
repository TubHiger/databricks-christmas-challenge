from pyspark.sql import functions as F, Window

# A. Move here: prices, key, columns, finite, valid
prices = ("open", "high", "low", "close", "volume")
key = ("source", "symbol", "bar_interval", "bar_date")
columns = (*key, *prices)

finite = " AND ".join(f"abs({name}) <= 1.7976931348623157E308D" for name in prices)
valid = f"""
  {finite}
  AND open > 0 AND high > 0 AND low > 0 AND close > 0 AND volume >= 0
  AND high >= greatest(open, close, low)
  AND low <= least(open, close, high)
"""


def classify_bars(bars):
    weekend = (
    (F.col("source") == "yahoo")
    & (F.col("bar_interval") == "1d")
    & F.col("symbol").isin("AAPL", "MSFT", "NVDA")
    & F.dayofweek("bar_date").isin(1, 7)
)
    fractional = (
    (F.col("source") == "yahoo")
    & (F.col("bar_interval") == "1d")
    & ((F.col("volume") % 1) != 0)
)
    classified = bars.dropDuplicates().withColumn(
    "reject_reason",
    F.when(F.col("missing_record"), F.lit("missing_or_unparseable_record"))
     .when(~F.coalesce(F.expr("""
         raw_date = CAST(bar_date AS STRING)
         AND bar_date >= CAST(requested_from AS DATE)
         AND bar_date < CAST(requested_to_exclusive AS DATE)
     """), F.lit(False)), F.lit("invalid_session_date"))
     .when(~F.coalesce(F.expr(valid), F.lit(False)), F.lit("invalid_ohlcv"))
     .when(weekend, F.lit("weekend_session"))
     .when(fractional, F.lit("fractional_volume"))
)
    classified = classified.withColumn(
        "valid_versions",
        F.sum(F.col("reject_reason").isNull().cast("int")).over(Window.partitionBy(*key)),
    ).withColumn(
        "reject_reason",
        F.when(F.col("reject_reason").isNull() & (F.col("valid_versions") > 1),
            F.lit("conflicting_bar_key")).otherwise(F.col("reject_reason"))
    )

    return classified