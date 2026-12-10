"""Load ONE landing file into ONE ODS table (initial load: empty the table, then load everything).

The three numbers that must agree (checked BEFORE and AFTER the table is touched):
    csv_rows    Python's csv module counts the records in the file        (independent second opinion)
    df_rows     Spark counts the records it read                          (before writing)
    table_rows  SELECT count(*) on the ODS table                          (after writing)
"""
import os

from pyspark.sql import functions as F

from common import config, postgres_sql
from common.ods_tables import ODS_METADATA_COLUMNS
from common.read_csv_files import count_records_with_python, read_csv_as_text

LAYER = "ods"


def load_file_into_ods_table(spark, landing_key, table):
    schema = config.settings()["schemas"]["ods"]
    path = config.landing_file(landing_key)
    name = f"{schema}.{table}"
    print(f"ODS LOAD {name} <- {path}")

    # 1) Read the file twice: with Python (count only) and with Spark
    csv_rows, header, bad_rows = count_records_with_python(path)
    df = read_csv_as_text(spark, path).withColumn("_source_file", F.lit(os.path.basename(path))).cache()
    df_rows = df.count()
    print(f"ODS LOAD {name}: csv_rows={csv_rows} df_rows={df_rows} columns={len(header)}")

    # 2) Checks that need no change in the database yet
    problems = []
    if csv_rows == 0:
        problems.append("the file has no data rows")
    if bad_rows:
        problems.append(f"{bad_rows} row(s) have a different number of fields than the header")
    if csv_rows != df_rows:
        problems.append(f"Python counted {csv_rows} records but Spark read {df_rows} (the file is read differently)")
    file_columns = [c for c in df.columns if c not in ODS_METADATA_COLUMNS]
    table_columns = [c for c in postgres_sql.table_columns(LAYER, schema, table) if c not in ODS_METADATA_COLUMNS]
    if set(file_columns) != set(table_columns):
        problems.append(f"columns differ. Only in the file: {sorted(set(file_columns) - set(table_columns))}. "
                        f"Only in the table: {sorted(set(table_columns) - set(file_columns))}")
    if problems:
        raise RuntimeError(f"{name}: NOT loaded. " + " | ".join(problems))

    # 3) Empty the table, then write everything
    postgres_sql.truncate_table(LAYER, schema, table)
    (df.write.format("jdbc").options(**config.jdbc(LAYER))
       .option("dbtable", name).option("batchsize", 1000).mode("append").save())

    # 4) Count what is really in the table
    table_rows = postgres_sql.count_rows(LAYER, schema, table)
    if table_rows != df_rows:
        raise RuntimeError(f"{name}: loaded {df_rows} rows from the file but the table has {table_rows}")
    print(f"ODS LOAD {name}: OK  csv_rows={csv_rows} df_rows={df_rows} table_rows={table_rows}")
    df.unpersist()
    return table_rows
