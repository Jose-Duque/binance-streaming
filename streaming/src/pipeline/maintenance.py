import logging
from datetime import datetime, timedelta, timezone

from pipeline.app import build_spark
from pipeline.config import adls_writes_enabled, load_settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("binance-maintenance")


def main() -> None:
    if not adls_writes_enabled():
        log.info("Gravações no ADLS desativadas; manutenção não iniciada")
        return

    settings = load_settings()
    spark = build_spark(settings)
    today = datetime.now(timezone.utc).date()
    tables = {
        settings.path("bronze", "binance_events"): settings.bronze_retention_days,
        settings.path("silver", "trades"): settings.silver_retention_days,
        settings.path("silver", "ticker"): settings.silver_retention_days,
    }

    try:
        for path, retention_days in tables.items():
            cutoff = (today - timedelta(days=retention_days)).isoformat()
            recent = (today - timedelta(days=2)).isoformat()
            log.info("manutenção %s (corte dt < %s)", path, cutoff)
            spark.sql(f"DELETE FROM delta.`{path}` WHERE dt < '{cutoff}'")
            spark.sql(f"OPTIMIZE delta.`{path}` WHERE dt >= '{recent}'")
            spark.sql(f"VACUUM delta.`{path}` RETAIN 168 HOURS")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()