from datetime import datetime, timezone
from decimal import Decimal

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import types as T

from gold_job import build_ohlc_1m, partition_dates, window_bounds


@pytest.fixture(scope="module")
def gold_spark():
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("test-gold-ohlc")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield spark
    spark.stop()


def test_window_bounds_and_partitions_cover_daily_schedule():
    now = datetime(2026, 12, 17, 12, 5, 47, tzinfo=timezone.utc)
    start, end = window_bounds(24, now)

    assert start == datetime(2026, 12, 16, 12, 5, tzinfo=timezone.utc)
    assert end == datetime(2026, 12, 17, 12, 5, tzinfo=timezone.utc)
    assert partition_dates(start, end) == ["2026-12-16", "2026-12-17"]


def test_window_bounds_rejects_non_positive_lookback():
    with pytest.raises(ValueError, match="positivo"):
        window_bounds(0)


def test_build_ohlc_uses_trade_order_and_buyer_initiated_volume(gold_spark):
    schema = T.StructType(
        [
            T.StructField("symbol", T.StringType(), False),
            T.StructField("trade_time", T.TimestampType(), False),
            T.StructField("trade_id", T.LongType(), False),
            T.StructField("price", T.DecimalType(20, 8), False),
            T.StructField("quantity", T.DecimalType(20, 8), False),
            T.StructField("is_buyer_maker", T.BooleanType(), False),
        ]
    )
    trades = gold_spark.createDataFrame(
        [
            ("BTCUSDT", datetime(2026, 12, 17, 12, 0, 10), 1, Decimal("10"), Decimal("2"), False),
            ("BTCUSDT", datetime(2026, 12, 17, 12, 0, 30), 2, Decimal("12"), Decimal("1"), True),
            ("BTCUSDT", datetime(2026, 12, 17, 12, 0, 30), 3, Decimal("11"), Decimal("3"), False),
        ],
        schema,
    )

    candle = build_ohlc_1m(trades).first()

    assert candle.window_start == datetime(2026, 12, 17, 12, 0)
    assert candle.open == Decimal("10.00000000")
    assert candle.high == Decimal("12.00000000")
    assert candle.low == Decimal("10.00000000")
    assert candle.close == Decimal("11.00000000")
    assert candle.volume == Decimal("6.00000000")
    assert candle.quote_volume == Decimal("65.0000000000000000")
    assert candle.taker_buy_volume == Decimal("5.00000000")
    assert candle.vwap == Decimal("10.83333333")
    assert candle.trade_count == 3
