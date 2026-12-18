from __future__ import annotations

import argparse
import logging
import re
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("binance-gold")

_SILVER_COLUMNS = [
    "symbol",
    "trade_id",
    "price",
    "quantity",
    "trade_time",
    "is_buyer_maker",
]
_GOLD_COLUMNS = [
    "symbol",
    "window_start",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "quote_volume",
    "taker_buy_volume",
    "vwap",
    "trade_count",
]
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Calcula candles Gold OHLC de 1 minuto.")
    parser.add_argument("--catalog", default="workspace")
    parser.add_argument("--schema", default="binance_gold")
    parser.add_argument("--secret-scope", default="binance")
    parser.add_argument("--lookback-hours", type=int, default=24)
    parser.add_argument(
        "--enable-adls-writes",
        action="store_true",
        help="Permite ler e gravar dados no ADLS; gera custos de armazenamento.",
    )
    args = parser.parse_args(argv)
    if args.lookback_hours <= 0:
        parser.error("--lookback-hours precisa ser um inteiro positivo")
    return args


def window_bounds(lookback_hours: int, now: datetime | None = None) -> tuple[datetime, datetime]:
    if lookback_hours <= 0:
        raise ValueError("lookback_hours precisa ser um inteiro positivo")

    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None:
        raise ValueError("now precisa incluir fuso horário")

    end = current.astimezone(timezone.utc).replace(second=0, microsecond=0)
    return end - timedelta(hours=lookback_hours), end


def partition_dates(start: datetime, end: datetime) -> list[str]:
    if start.tzinfo is None or end.tzinfo is None or start >= end:
        raise ValueError("o intervalo precisa ser crescente e incluir fuso horário")

    day = start.astimezone(timezone.utc).date()
    last_day = (end.astimezone(timezone.utc) - timedelta(microseconds=1)).date()
    dates = []
    while day <= last_day:
        dates.append(day.isoformat())
        day += timedelta(days=1)
    return dates


def build_ohlc_1m(trades: DataFrame) -> DataFrame:
    from pyspark.sql import functions as F

    valid = trades.where(
        F.col("symbol").isNotNull()
        & F.col("trade_time").isNotNull()
        & F.col("trade_id").isNotNull()
        & F.col("price").isNotNull()
        & F.col("quantity").isNotNull()
    )
    order = F.struct(F.col("trade_time"), F.col("trade_id"))
    price = F.col("price").cast("decimal(38,8)")
    quantity = F.col("quantity").cast("decimal(38,8)")
    quote_value = (price * quantity).cast("decimal(38,16)")
    buyer_quantity = F.when(F.col("is_buyer_maker") == F.lit(False), quantity).otherwise(F.lit(0).cast("decimal(38,8)"))

    aggregated = (
        valid.withColumn("_window", F.window(F.col("trade_time"), "1 minute"))
        .groupBy("symbol", "_window")
        .agg(
            F.min_by(F.col("price"), order).alias("open"),
            F.max(F.col("price")).alias("high"),
            F.min(F.col("price")).alias("low"),
            F.max_by(F.col("price"), order).alias("close"),
            F.sum(quantity).alias("volume"),
            F.sum(quote_value).alias("quote_volume"),
            F.sum(buyer_quantity).alias("taker_buy_volume"),
            F.count(F.lit(1)).cast("long").alias("trade_count"),
        )
        .withColumn(
            "vwap",
            (F.col("quote_volume") / F.col("volume")).cast("decimal(38,8)"),
        )
    )

    return aggregated.select(
        "symbol",
        F.col("_window.start").alias("window_start"),
        F.col("open").cast("decimal(38,8)").alias("open"),
        F.col("high").cast("decimal(38,8)").alias("high"),
        F.col("low").cast("decimal(38,8)").alias("low"),
        F.col("close").cast("decimal(38,8)").alias("close"),
        F.col("volume").cast("decimal(38,8)").alias("volume"),
        F.col("quote_volume").cast("decimal(38,16)").alias("quote_volume"),
        F.col("taker_buy_volume").cast("decimal(38,8)").alias("taker_buy_volume"),
        F.col("vwap"),
        "trade_count",
    )


def read_silver_trades(table_uri: str, storage_options: dict[str, str], dates: list[str]) -> Any:
    from deltalake import DeltaTable

    silver = DeltaTable(table_uri, storage_options=storage_options)
    return silver.to_pyarrow_table(
        partitions=[("dt", "in", dates)],
        columns=_SILVER_COLUMNS,
    )


def _arrow_gold_table(gold: DataFrame) -> Any:
    import pyarrow as pa

    schema = pa.schema(
        [
            pa.field("symbol", pa.string(), nullable=False),
            pa.field("window_start", pa.timestamp("us"), nullable=False),
            pa.field("open", pa.decimal128(38, 8)),
            pa.field("high", pa.decimal128(38, 8)),
            pa.field("low", pa.decimal128(38, 8)),
            pa.field("close", pa.decimal128(38, 8)),
            pa.field("volume", pa.decimal128(38, 8)),
            pa.field("quote_volume", pa.decimal128(38, 16)),
            pa.field("taker_buy_volume", pa.decimal128(38, 8)),
            pa.field("vwap", pa.decimal128(38, 8)),
            pa.field("trade_count", pa.int64()),
        ]
    )
    return pa.Table.from_pandas(
        gold.select(*_GOLD_COLUMNS).toPandas(),
        schema=schema,
        preserve_index=False,
    )


def _quoted_identifier(value: str) -> str:
    if not _IDENTIFIER.fullmatch(value):
        raise ValueError(f"identificador SQL inválido: {value!r}")
    return f"`{value}`"


def merge_into_unity_catalog(spark: SparkSession, gold: DataFrame, catalog: str, schema: str) -> None:
    q_catalog = _quoted_identifier(catalog)
    q_schema = _quoted_identifier(schema)
    q_table = f"{q_catalog}.{q_schema}.`ohlc_1m`"
    source_view = "_gold_ohlc_source"
    q_source = _quoted_identifier(source_view)

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {q_catalog}.{q_schema}")
    gold.createOrReplaceTempView(source_view)
    try:
        spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {q_table}
            USING DELTA
            CLUSTER BY (symbol, window_start)
            AS SELECT * FROM {q_source} WHERE 1 = 0
            """
        )
        spark.sql(
            f"""
            MERGE INTO {q_table} AS target
            USING {q_source} AS source
            ON target.symbol = source.symbol
              AND target.window_start = source.window_start
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )
    finally:
        spark.catalog.dropTempView(source_view)


def export_to_adls(table_uri: str, source: Any, storage_options: dict[str, str]) -> None:
    from deltalake import DeltaTable, write_deltalake

    if not DeltaTable.is_deltatable(table_uri, storage_options=storage_options):
        write_deltalake(table_uri, source, storage_options=storage_options)
        return

    target = DeltaTable(table_uri, storage_options=storage_options)
    (
        target.merge(
            source=source,
            predicate="target.symbol = source.symbol AND target.window_start = source.window_start",
            source_alias="source",
            target_alias="target",
        )
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute()
    )


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    if not args.enable_adls_writes:
        log.info("Gravações no ADLS desativadas; job Gold não iniciado")
        return

    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    from databricks.sdk.runtime import dbutils

    account = dbutils.secrets.get(scope=args.secret_scope, key="ADLS_ACCOUNT_NAME")
    account_key = dbutils.secrets.get(scope=args.secret_scope, key="ADLS_ACCOUNT_KEY")
    container = dbutils.secrets.get(scope=args.secret_scope, key="ADLS_CONTAINER")
    storage_options = {"account_name": account, "account_key": account_key}

    start, end = window_bounds(args.lookback_hours)
    dates = partition_dates(start, end)
    silver_uri = f"az://{container}/silver/trades"
    gold_uri = f"az://{container}/gold/ohlc_1m"
    log.info("processando Silver entre %s e %s UTC", start.isoformat(), end.isoformat())

    silver = read_silver_trades(silver_uri, storage_options, dates)
    if silver.num_rows == 0:
        log.warning("nenhuma linha encontrada em silver/trades para %s", dates)
        return

    spark = SparkSession.builder.appName("binance-gold-ohlc-1m").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    gold = None
    try:
        trades = spark.createDataFrame(silver.to_pandas())
        start_utc = start.replace(tzinfo=None)
        end_utc = end.replace(tzinfo=None)
        trades = trades.where((F.col("trade_time") >= F.lit(start_utc)) & (F.col("trade_time") < F.lit(end_utc)))
        gold = build_ohlc_1m(trades).cache()
        row_count = gold.count()
        if row_count == 0:
            log.warning("nenhum candle foi produzido no intervalo solicitado")
            return

        arrow_gold = _arrow_gold_table(gold)
        merge_into_unity_catalog(spark, gold, args.catalog, args.schema)
        export_to_adls(gold_uri, arrow_gold, storage_options)
        log.info("Gold atualizada: %d candles em %s", row_count, gold_uri)
    finally:
        if gold is not None:
            gold.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
