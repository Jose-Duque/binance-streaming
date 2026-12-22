from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

BRONZE_SCHEMA = T.StructType(
    [
        T.StructField("key", T.StringType(), True),
        T.StructField("value", T.StringType(), False),
        T.StructField("topic", T.StringType(), False),
        T.StructField("partition", T.IntegerType(), False),
        T.StructField("offset", T.LongType(), False),
        T.StructField("dt", T.DateType(), False),
    ]
)

TRADE_SCHEMA = T.StructType(
    [
        T.StructField("event_type", T.StringType(), True),
        T.StructField("event_time", T.LongType(), True),
        T.StructField("symbol", T.StringType(), True),
        T.StructField("trade_id", T.LongType(), True),
        T.StructField("price", T.StringType(), True),
        T.StructField("quantity", T.StringType(), True),
        T.StructField("trade_time", T.LongType(), True),
        T.StructField("is_buyer_maker", T.BooleanType(), True),
        T.StructField("ingested_at", T.LongType(), True),
    ]
)

TICKER_SCHEMA = T.StructType(
    [
        T.StructField("event_type", T.StringType(), True),
        T.StructField("event_time", T.LongType(), True),
        T.StructField("symbol", T.StringType(), True),
        T.StructField("price_change", T.StringType(), True),
        T.StructField("price_change_pct", T.StringType(), True),
        T.StructField("last_price", T.StringType(), True),
        T.StructField("open_price", T.StringType(), True),
        T.StructField("high_price", T.StringType(), True),
        T.StructField("low_price", T.StringType(), True),
        T.StructField("base_volume", T.StringType(), True),
        T.StructField("quote_volume", T.StringType(), True),
        T.StructField("trade_count", T.LongType(), True),
        T.StructField("ingested_at", T.LongType(), True),
    ]
)

_DECIMAL = T.DecimalType(20, 8)


def bronze_from_kafka(kafka_df: DataFrame) -> DataFrame:
    return kafka_df.select(
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.to_date(F.current_timestamp()).alias("dt"),
    )


def _payloads(bronze_df: DataFrame, topic: str, schema: T.StructType) -> DataFrame:
    return (
        bronze_df.where(F.col("topic") == topic)
        .select(F.from_json(F.col("value"), schema).alias("payload"))
        .where(F.col("payload").isNotNull())
        .select("payload.*")
        .where(F.col("symbol").isNotNull())
    )


def silver_trades(bronze_df: DataFrame, topic: str) -> DataFrame:
    parsed = _payloads(bronze_df, topic, TRADE_SCHEMA)
    trade_time = F.timestamp_millis(F.col("trade_time"))
    return parsed.select(
        F.col("event_time").alias("event_time_ms"),
        F.col("symbol"),
        F.col("trade_id"),
        F.col("price").cast(_DECIMAL).alias("price"),
        F.col("quantity").cast(_DECIMAL).alias("quantity"),
        trade_time.alias("trade_time"),
        F.col("is_buyer_maker"),
        F.timestamp_millis(F.col("ingested_at")).alias("ingested_at"),
        F.to_date(trade_time).alias("dt"),
    ).where(F.col("trade_id").isNotNull() & F.col("trade_time").isNotNull())


def silver_ticker(bronze_df: DataFrame, topic: str) -> DataFrame:
    parsed = _payloads(bronze_df, topic, TICKER_SCHEMA)
    event_time = F.timestamp_millis(F.col("event_time"))
    return parsed.select(
        event_time.alias("event_time"),
        F.col("symbol"),
        F.col("price_change").cast(_DECIMAL).alias("price_change"),
        F.col("price_change_pct").cast(_DECIMAL).alias("price_change_pct"),
        F.col("last_price").cast(_DECIMAL).alias("last_price"),
        F.col("open_price").cast(_DECIMAL).alias("open_price"),
        F.col("high_price").cast(_DECIMAL).alias("high_price"),
        F.col("low_price").cast(_DECIMAL).alias("low_price"),
        F.col("base_volume").cast(_DECIMAL).alias("base_volume"),
        F.col("quote_volume").cast(_DECIMAL).alias("quote_volume"),
        F.col("trade_count"),
        F.timestamp_millis(F.col("ingested_at")).alias("ingested_at"),
        F.to_date(event_time).alias("dt"),
    ).where(F.col("event_time").isNotNull())


def dedupe_trades(trades_df: DataFrame) -> DataFrame:
    return trades_df.withWatermark("trade_time", "10 minutes").dropDuplicatesWithinWatermark(
        ["symbol", "trade_id"]
    )


def dedupe_ticker(ticker_df: DataFrame) -> DataFrame:
    return ticker_df.withWatermark("event_time", "10 minutes").dropDuplicatesWithinWatermark(
        ["symbol", "event_time"]
    )