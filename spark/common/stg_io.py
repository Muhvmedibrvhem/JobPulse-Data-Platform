"""Small helpers shared by the STG helper-table jobs: read an STG table as dicts, replace a table with rows."""
from common import config, postgres_sql
from common.stg_dimensions import read_stg_table


def rows_of(spark, table, where=None):
    df = read_stg_table(spark, table)
    return [r.asDict() for r in (df.where(where) if where else df).collect()]


def replace_table(spark, table, rows, ddl_schema, decimal_column=None):
    schema = config.settings()["schemas"]["stg"]
    df = spark.createDataFrame(rows, ddl_schema)
    if decimal_column:
        df = df.withColumn(decimal_column, df[decimal_column].cast("decimal(3,2)"))
    postgres_sql.truncate_table("stg", schema, table)
    (df.coalesce(1).write.format("jdbc").options(**config.jdbc("stg")).option("dbtable", f"{schema}.{table}")
       .option("batchsize", 1000).mode("append").save())
    in_table = postgres_sql.count_rows("stg", schema, table)
    if in_table != len(rows):
        raise RuntimeError(f"stg.{table}: wrote {len(rows)} rows but the table has {in_table}")
    print(f"STG HELPERS stg.{table}: OK rows={in_table}")