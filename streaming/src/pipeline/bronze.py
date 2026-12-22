from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQuery

from pipeline.config import Settings
from pipeline.transformations import BRONZE_SCHEMA, bronze_from_kafka


def ensure_bronze_table(spark: SparkSession, settings: Settings) -> None:
    (
        spark.createDataFrame([], BRONZE_SCHEMA)
        .write.format("delta")
        .mode("append")
        .partitionBy("dt")
        .save(settings.path("bronze", "binance_events"))
    )


def start_bronze(spark: SparkSession, settings: Settings) -> StreamingQuery:
    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.bootstrap_servers)
        .option("subscribe", f"{settings.topic_trades},{settings.topic_ticker}")
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 200000)
        .option("failOnDataLoss", "false")
        .load()
    )
    return (
        bronze_from_kafka(kafka_df)
        .writeStream.format("delta")
        .queryName("bronze_binance_events")
        .outputMode("append")
        .partitionBy("dt")
        .option("checkpointLocation", settings.path("checkpoints", "bronze_binance_events"))
        .trigger(processingTime=settings.trigger)
        .start(settings.path("bronze", "binance_events"))
    )