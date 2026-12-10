"""Incremental load: ADD the rows of one landing file to one ODS table (the table is NOT emptied).

Rows are skipped, not loaded, when their key (link) is already in the table, so loading the same file twice adds nothing.
Every row of the file is explained:    csv_rows = new + already_loaded + repeated_in_file + without_key
and the table must grow by exactly the new rows.
"""
import os

from pyspark.sql import functions as F

from common import config, postgres_sql
from common.ods_tables import ODS_METADATA_COLUMNS
from common.read_csv_files import count_records_with_python, read_csv_as_text

LAYER = "ods"


def append_file_into_ods_table(spark, landing_key, table, key):
    """Returns a dict with the numbers (csv_rows, new_rows, ...). csv_rows = 0 means: nothing to load."""
    schema = config.settings()["schemas"]["ods"]
    path = config.landing_file(landing_key)
    name = f"{schema}.{table}"
    print(f"ODS APPEND {name} <- {path}")

    csv_rows, header, bad_rows = count_records_with_python(path)
    if csv_rows == 0:
        print(f"ODS APPEND {name}: the file has no data rows. Nothing to load.")
        return {"csv_rows": 0, "new_rows": 0}

    df = read_csv_as_text(spark, path).withColumn("_source_file", F.lit(os.path.basename(path))).cache()
    df_rows = df.count()
    problems = []
    if bad_rows:
        problems.append(f"{bad_rows} row(s) have a different number of fields than the header")
    if csv_rows != df_rows:
        problems.append(f"Python counted {csv_rows} records but Spark read {df_rows}")
    file_columns = {c for c in df.columns if c not in ODS_METADATA_COLUMNS}
    table_columns = {c for c in postgres_sql.table_columns(LAYER, schema, table) if c not in ODS_METADATA_COLUMNS}
    if file_columns != table_columns:
        problems.append(f"columns differ. Only in the file: {sorted(file_columns - table_columns)}. "
                        f"Only in the table: {sorted(table_columns - file_columns)}")
    if problems:
        raise RuntimeError(f"{name}: NOT loaded. " + " | ".join(problems))

    with_key = df.where(F.col(key).isNotNull())
    without_key = df_rows - with_key.count()
    unique_in_file = with_key.dropDuplicates([key])
    repeated = with_key.count() - unique_in_file.count()
    existing = spark.read.format("jdbc").options(**config.jdbc(LAYER)).option("dbtable", name).load().select(key)
    new = unique_in_file.join(existing, key, "left_anti").cache()
    new_rows = new.count()
    already = unique_in_file.count() - new_rows
    if csv_rows != new_rows + already + repeated + without_key:
        raise RuntimeError(f"{name}: {csv_rows} rows in the file but only {new_rows + already + repeated + without_key} explained")
    print(f"ODS APPEND {name}: csv_rows={csv_rows} new={new_rows} already_loaded={already} "
          f"repeated_in_file={repeated} without_{key}={without_key}")
    if without_key:
        print(f"ODS APPEND {name}: WARNING {without_key} row(s) have no {key} and were NOT loaded.")

    before = postgres_sql.count_rows(LAYER, schema, table)
    if new_rows:
        (new.write.format("jdbc").options(**config.jdbc(LAYER))
            .option("dbtable", name).option("batchsize", 1000).mode("append").save())
    after = postgres_sql.count_rows(LAYER, schema, table)
    if after != before + new_rows:
        raise RuntimeError(f"{name}: had {before} rows, added {new_rows}, but now has {after}")
    print(f"ODS APPEND {name}: OK table_rows {before} -> {after}")
    df.unpersist()
    return {"csv_rows": csv_rows, "new_rows": new_rows, "already_loaded": already}