#!/usr/bin/env bash
set -euo pipefail

SPARK_HOME="${SPARK_HOME:-/opt/spark}"
PACKAGES="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,io.delta:delta-spark_2.12:3.3.2,org.apache.hadoop:hadoop-azure:3.3.4"

exec "$SPARK_HOME/bin/spark-submit" \
  --master 'local[*]' \
  --packages "$PACKAGES" \
  --conf spark.jars.ivy=/opt/ivy \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  --conf spark.ui.enabled=true \
  --conf spark.ui.port=4040 \
  --conf spark.ui.bindAddress=0.0.0.0 \
  --conf spark.driver.bindAddress=0.0.0.0 \
  "$@"