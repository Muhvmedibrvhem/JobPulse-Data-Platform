from pyspark.sql import SparkSession


def get_spark(app_name: str) -> SparkSession:
    """The master URL, memory and driver host come from spark-submit (spark/bin/submit.sh).
    Our tables are small, so shuffles use 2 partitions (Spark's default of 200 would mean 200 tiny tasks)."""
    return (SparkSession.builder.appName(app_name)
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate())
