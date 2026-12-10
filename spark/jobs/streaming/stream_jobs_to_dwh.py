"""stream_jobs_to_dwh: the Spark Structured Streaming job of JobPulse. It runs all the time (a service in docker compose).

    Kafka topic jobpulse.jobs.raw -> micro-batch -> ods.obt_job -> stg -> dwh        (invalid messages -> jobpulse.jobs.dlq)

For every micro-batch (up to STREAM_MAX_OFFSETS messages, every STREAM_TRIGGER_SECONDS):
  1. ODS, in ONE database transaction: run_id = the time of the batch (Cairo time, never smaller than any run_id already
     in ODS); a job whose link is already in ODS is skipped, so a repeated message adds nothing.
  2. The pipeline (common/stream_pipeline.py): everything above the watermark goes through STG and then the DWH with the same
     functions as the batch DAG (common/incremental_steps.py), in the SAME Spark session, so no step pays for starting Spark.
Every STREAM_CATCH_UP_SECONDS (30) the pipeline also runs when no message came, so what an earlier batch left half done
(a restart, a failure) is finished without waiting for the next job.
A failed pipeline is tried 3 times. If it still fails the job stops with the error (docker restarts it a few times, then
leaves it stopped). The Kafka offsets are in the checkpoint folder: a batch that did not finish is run again, and every
step skips what is already done.

Environment: KAFKA_BOOTSTRAP, KAFKA_TOPIC_JOBS, KAFKA_TOPIC_DLQ, STREAM_CHECKPOINT, STREAM_MAX_OFFSETS,
STREAM_TRIGGER_SECONDS, STREAM_CATCH_UP_SECONDS, STREAM_TIMEZONE, STREAM_HEARTBEAT (see common/stream_heartbeat.py).
"""
import os
import sys
import threading
from datetime import datetime, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))

import json

import pendulum
from pyspark.sql import functions as F

from common import config, incremental_steps, postgres_sql, stream_heartbeat
from common.check_layer_counts import dwh_count_problems, stg_count_problems
from common.job_message import normalize_job
from common.session import get_spark
from common.stream_pipeline import run_with_retries

RUN_ID_FORMAT = "%Y%m%d-%H%M%S"
METADATA_COLUMNS = ("_ingested_at", "_source_file")
TABLE = "obt_job"


class PostgresIO:
    """What stream_pipeline needs from the database."""

    def __init__(self):
        self.ods_schema = config.settings()["schemas"]["ods"]

    def get_watermark(self, layer):
        return postgres_sql.get_watermark("jobs", layer)

    def set_watermark(self, layer, run_id):
        postgres_sql.set_watermark("jobs", layer, run_id)

    def max_run_id(self):
        return postgres_sql.max_value("ods", self.ods_schema, TABLE, "run_id")

    def stg_problems(self, upper):
        return stg_count_problems(upper)

    def dwh_problems(self):
        return dwh_count_problems()


def quote(name):
    return '"' + name.replace('"', '""') + '"'


def open_connection(spark):
    """A JDBC connection made through the JVM of Spark, with the same settings as every other job (config.jdbc)."""
    options = config.jdbc("ods")
    properties = spark._jvm.java.util.Properties()
    properties.setProperty("user", options["user"])
    properties.setProperty("password", options["password"])
    return spark._jvm.org.postgresql.Driver().connect(options["url"], properties)


def next_run_id(conn, schema, timezone):
    """Now (Cairo time), but at least one second after the largest run_id in ODS."""
    result = conn.createStatement().executeQuery("SELECT max(run_id) FROM %s.%s" % (quote(schema), quote(TABLE)))
    result.next()
    last = result.getString(1)
    candidate = pendulum.now(timezone).naive().replace(microsecond=0)
    if last:
        try:
            candidate = max(candidate, datetime.strptime(last[:15], RUN_ID_FORMAT) + timedelta(seconds=1))
        except ValueError:
            pass
    return candidate.strftime(RUN_ID_FORMAT)


def write_jobs(spark, jobs, source, timezone):
    """Adds the jobs whose link is not in the table yet, in one transaction. Returns (run_id, inserted)."""
    schema = config.settings()["schemas"]["ods"]
    conn = open_connection(spark)
    try:
        conn.setAutoCommit(False)
        result = conn.createStatement().executeQuery(
            "SELECT column_name FROM information_schema.columns WHERE table_schema = '%s' AND table_name = '%s' "
            "ORDER BY ordinal_position" % (schema, TABLE))
        all_columns = []
        while result.next():
            all_columns.append(result.getString(1))
        if not all_columns:
            raise RuntimeError("%s.%s does not exist" % (schema, TABLE))
        data_columns = [c for c in all_columns if c not in METADATA_COLUMNS]
        has_source = "_source_file" in all_columns
        write_columns = data_columns + (["_source_file"] if has_source else [])
        run_id = next_run_id(conn, schema, timezone)
        target = "%s.%s" % (quote(schema), quote(TABLE))
        statement = conn.prepareStatement(
            "INSERT INTO %s (%s) SELECT %s WHERE NOT EXISTS (SELECT 1 FROM %s WHERE link = ?::text)"
            % (target, ", ".join(quote(c) for c in write_columns), ", ".join("?::text" for _ in write_columns), target))
        for job in jobs:
            values = [run_id if c == "run_id" else job.get(c) for c in data_columns]
            if has_source:
                values.append(source)
            for position, value in enumerate(values, start=1):
                statement.setString(position, value)
            statement.setString(len(values) + 1, job["link"])
            statement.addBatch()
        counts = statement.executeBatch()
        inserted = sum(c for c in counts if c > 0)
        conn.commit()
        return run_id, inserted
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()


def send_to_dead_letters(spark, bootstrap, topic, items):
    """items: [(key, json text)]. Written with the Kafka sink of Spark."""
    (spark.createDataFrame(items, "key string, value string").write.format("kafka")
          .option("kafka.bootstrap.servers", bootstrap).option("topic", topic).save())


def main():
    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
    topic = os.getenv("KAFKA_TOPIC_JOBS", "jobpulse.jobs.raw")
    dlq_topic = os.getenv("KAFKA_TOPIC_DLQ", "jobpulse.jobs.dlq")
    checkpoint = os.getenv("STREAM_CHECKPOINT", "/opt/jobpulse/checkpoints/jobs_to_ods")
    timezone = os.getenv("STREAM_TIMEZONE", "Africa/Cairo")
    source = "kafka:" + topic
    io = PostgresIO()

    if not io.get_watermark("ods_to_stg") or not io.get_watermark("stg_to_dwh"):
        raise RuntimeError("ops.watermark (jobs, ods_to_stg / stg_to_dwh) is empty: run the initial load first "
                           "(its last task, set_initial_watermarks, sets them).")

    spark = get_spark("stream_jobs_to_dwh")
    spark.sparkContext.setLogLevel("WARN")
    stream_heartbeat.start_thread()           # the DAGs look at this file to know that the job is running

    lock = threading.Lock()                   # a micro-batch and the catch-up never run the pipeline at the same time

    def run_pipeline(session):
        timings = run_with_retries(session, io, incremental_steps)
        session.catalog.clearCache()
        if timings:
            print("STREAM pipeline: " + " | ".join("%s %ss" % (k, v) for k, v in timings.items())
                  + " | total %ss" % round(sum(timings.values()), 1), flush=True)

    def process_batch(batch, batch_id):
        with lock:
            handle_batch(batch, batch_id)

    def handle_batch(batch, batch_id):
        session = batch.sparkSession          # the session of the stream: all the steps use it
        rows = (batch.select(F.col("key").cast("string").alias("key"), F.col("value").cast("string").alias("value"),
                             "topic", "partition", "offset").collect())
        jobs, bad = [], []
        for row in rows:
            try:
                jobs.append(normalize_job(json.loads(row["value"])))
            except Exception as error:
                bad.append((row["key"], json.dumps({"error": str(error), "topic": row["topic"], "partition": row["partition"],
                                                    "offset": row["offset"], "payload": (row["value"] or "")[:100000]},
                                                   ensure_ascii=False)))
        unique = list({job["link"]: job for job in jobs}.values())      # the last copy of a link wins
        run_id, inserted = None, 0
        if unique:
            run_id, inserted = write_jobs(session, unique, source, timezone)
        if bad:
            send_to_dead_letters(session, bootstrap, dlq_topic, bad)
        if rows:
            print("STREAM batch %s: messages=%s valid=%s invalid=%s inserted=%s already_in_ods=%s run_id=%s"
                  % (batch_id, len(rows), len(jobs), len(bad), inserted, len(unique) - inserted, run_id), flush=True)

        # always: it also finishes what an earlier batch left half done (the watermarks say what is missing)
        run_pipeline(session)

    stream = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", bootstrap)
              .option("subscribe", topic)
              .option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", int(os.getenv("STREAM_MAX_OFFSETS", "500")))
              .option("failOnDataLoss", "false")
              .load())
    print("Reading %s from %s. Checkpoint: %s" % (topic, bootstrap, checkpoint), flush=True)
    query = (stream.writeStream.foreachBatch(process_batch)
             .option("checkpointLocation", checkpoint)
             .trigger(processingTime="%s seconds" % os.getenv("STREAM_TRIGGER_SECONDS", "5"))
             .start())
    catch_up = float(os.getenv("STREAM_CATCH_UP_SECONDS", "30"))
    while not query.awaitTermination(catch_up):     # True = the query ended (an error is raised here)
        if lock.acquire(False):
            try:
                run_pipeline(spark)
            except Exception:
                query.stop()                       # stop reading too, then end with the error
                raise
            finally:
                lock.release()


if __name__ == "__main__":
    main()
