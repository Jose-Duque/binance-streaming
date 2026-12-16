from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from pipeline.config import Settings
from pipeline.transformations import dedupe_ticker, dedupe_trades, silver_ticker, silver_trades


def _bronze_stream(spark: SparkSession, settings: Settings) -> DataFrame:
    return (
        spark.readStream.format("delta")
        .option("maxFilesPerTrigger", 500)
        .load(settings.path("bronze", "binance_events"))
    )


def start_silver_trades(spark: SparkSession, settings: Settings) -> StreamingQuery:
    trades = dedupe_trades(silver_trades(_bronze_stream(spark, settings), settings.topic_trades))
    return (
        trades.writeStream.format("delta")
        .queryName("silver_trades")
        .outputMode("append")
        .partitionBy("dt")
        .option("checkpointLocation", settings.path("checkpoints", "silver_trades"))
        .trigger(processingTime=settings.trigger)
        .start(settings.path("silver", "trades"))
    )


def start_silver_ticker(spark: SparkSession, settings: Settings) -> StreamingQuery:
    ticker = dedupe_ticker(silver_ticker(_bronze_stream(spark, settings), settings.topic_ticker))
    return (
        ticker.writeStream.format("delta")
        .queryName("silver_ticker")
        .outputMode("append")
        .partitionBy("dt")
        .option("checkpointLocation", settings.path("checkpoints", "silver_ticker"))
        .trigger(processingTime=settings.trigger)
        .start(settings.path("silver", "ticker"))
    )