#!/bin/sh
# Starts the Spark Connect server (sc://<host>:15002) in the foreground, or runs whatever command it is given.
set -eu
CONF=""
if [ -n "${MINIO_ROOT_USER:-}" ]; then
  CONF="--conf spark.hadoop.fs.s3a.access.key=${MINIO_ROOT_USER} --conf spark.hadoop.fs.s3a.secret.key=${MINIO_ROOT_PASSWORD}"
fi
if [ "$#" -gt 0 ]; then
  exec "$@"
fi
# shellcheck disable=SC2086
exec /opt/spark/bin/spark-submit --class org.apache.spark.sql.connect.service.SparkConnectServer \
  --master "local[${SPARK_CORES:-2}]" --driver-memory "${SPARK_DRIVER_MEMORY:-1536m}" \
  --conf spark.driver.bindAddress=0.0.0.0 --conf spark.sql.warehouse.dir=/var/lib/unitycatalog/data/spark-warehouse \
  $CONF spark-internal
