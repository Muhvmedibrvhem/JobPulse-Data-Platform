#!/usr/bin/env bash
# Usage: submit.sh /opt/jobpulse/spark/jobs/some_job.py [job args...]
# Runs a PySpark job on the Spark cluster. Everything comes from environment variables.
set -euo pipefail
exec spark-submit \
  --master "${SPARK_MASTER_URL}" \
  --conf spark.driver.host="${SPARK_DRIVER_HOST}" \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.driver.port=7078 \
  --conf spark.blockManager.port=7079 \
  --conf spark.executor.memory="${SPARK_EXECUTOR_MEMORY}" \
  --conf spark.cores.max="${SPARK_APP_CORES:-1}" \
  --conf spark.pyspark.python=python3 \
  "$@"
