import logging

from pyspark.sql import SparkSession

from pipeline.bronze import ensure_bronze_table, start_bronze
from pipeline.config import Settings, adls_writes_enabled, load_settings
from pipeline.silver import start_silver_ticker, start_silver_trades

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("binance-streaming")


def build_spark(settings: Settings) -> SparkSession:
    return (
        SparkSession.builder.appName("binance-streaming")
        .config(
            f"spark.hadoop.fs.azure.account.key.{settings.account}.dfs.core.windows.net",
            settings.account_key,
        )
        .getOrCreate()
    )


def main() -> None:
    if not adls_writes_enabled():
        log.info("Gravações no ADLS desativadas; pipeline não iniciado")
        return

    settings = load_settings()
    spark = build_spark(settings)
    spark.sparkContext.setLogLevel("WARN")

    try:
        ensure_bronze_table(spark, settings)
        queries = [
            start_bronze(spark, settings),
            start_silver_trades(spark, settings),
            start_silver_ticker(spark, settings),
        ]
        log.info("streams ativos: %s", [query.name for query in queries])
        spark.streams.awaitAnyTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()