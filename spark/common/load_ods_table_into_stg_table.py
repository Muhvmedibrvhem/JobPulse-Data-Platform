"""Clean ONE ODS table into ONE STG table (initial load: replace the rows, then load everything).

The numbers that must agree (checked BEFORE the STG table is touched, and again after):
    ods_rows     SELECT count(*) on the ODS table
    df_rows      rows Spark read from it (must equal ods_rows)
    stg_rows     rows after cleaning
    ods_rows == stg_rows + removed_null_key + removed_duplicates     (every missing row is explained)
    table_rows   SELECT count(*) on the STG table after the write (must equal stg_rows)
"""
import argparse

from common import config, postgres_sql
from common.ods_tables import ODS_METADATA_COLUMNS

ODS_LAYER, STG_LAYER = "ods", "stg"


def parse_initial_mode():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["initial", "incremental"], default="initial")
    if parser.parse_args().mode != "initial":
        raise SystemExit("Only --mode initial exists for this job (the incremental load uses spark/jobs/incremental/*).")


def load_ods_table_into_stg_table(spark, ods_table, stg_table, clean, keep_where=None):
    """clean: function(raw DataFrame) -> CleanResult (see stg_cleaning.py).
    keep_where: SQL condition for the rows that must SURVIVE the reload (dimensions keep their Unknown row, key -1).
                The rows of the load itself are everything else."""
    settings = config.settings()["schemas"]
    ods_name, stg_name = f"{settings['ods']}.{ods_table}", f"{settings['stg']}.{stg_table}"
    print(f"STG LOAD {stg_name} <- {ods_name}")

    # 1) Read ODS and compare with a plain SELECT count(*)
    ods_rows = postgres_sql.count_rows(ODS_LAYER, settings["ods"], ods_table)
    raw = (spark.read.format("jdbc").options(**config.jdbc(ODS_LAYER)).option("dbtable", ods_name).load()
                .drop(*ODS_METADATA_COLUMNS).cache())
    df_rows = raw.count()

    # 2) Clean, and explain every row that does not arrive
    result = clean(raw)
    cleaned = result.df.cache()
    stg_rows = cleaned.count()
    explained = stg_rows + result.removed_null_key + result.removed_duplicates
    print(f"STG LOAD {stg_name}: ods_rows={ods_rows} df_rows={df_rows} removed_null_key={result.removed_null_key} "
          f"removed_duplicates={result.removed_duplicates} stg_rows={stg_rows}")
    if result.conflicting_duplicates:
        print(f"STG LOAD {stg_name}: WARNING {result.conflicting_duplicates} key(s) had duplicate rows that DIFFER; "
              f"the most complete row was kept. Look at the ODS table.")
    if result.cast_failures:
        print(f"STG LOAD {stg_name}: WARNING values that could not be converted (set to NULL): {result.cast_failures}")

    problems = []
    if ods_rows != df_rows:
        problems.append(f"SELECT count(*) gives {ods_rows} but Spark read {df_rows}")
    if ods_rows != explained:
        problems.append(f"{ods_rows} ODS rows but {explained} are explained (stg_rows + removed rows)")
    table_columns = postgres_sql.table_columns(STG_LAYER, settings["stg"], stg_table)
    if set(cleaned.columns) != set(table_columns):
        problems.append(f"columns differ. Only in the data: {sorted(set(cleaned.columns) - set(table_columns))}. "
                        f"Only in the table: {sorted(set(table_columns) - set(cleaned.columns))}")
    if problems:
        raise RuntimeError(f"{stg_name}: NOT loaded. " + " | ".join(problems))

    # 3) Replace the rows, then write everything
    if keep_where:
        postgres_sql.delete_rows(STG_LAYER, settings["stg"], stg_table, f"NOT ({keep_where})")
    else:
        postgres_sql.truncate_table(STG_LAYER, settings["stg"], stg_table)
    (cleaned.select(*table_columns).coalesce(1).write.format("jdbc").options(**config.jdbc(STG_LAYER))
            .option("dbtable", stg_name).option("batchsize", 1000).mode("append").save())

    # 4) Count what is really in the table (without the rows that were kept on purpose)
    where = f"NOT ({keep_where})" if keep_where else None
    table_rows = postgres_sql.count_rows(STG_LAYER, settings["stg"], stg_table, where)
    if table_rows != stg_rows:
        raise RuntimeError(f"{stg_name}: wrote {stg_rows} rows but the table has {table_rows}")
    print(f"STG LOAD {stg_name}: OK  ods_rows={ods_rows} stg_rows={stg_rows} table_rows={table_rows}")
    postgres_sql.record_load_audit(STG_LAYER, settings["stg"], stg_table, ods_table, ods_rows,
                                    result.removed_null_key, result.removed_duplicates, stg_rows, keep_where)
    raw.unpersist()
    cleaned.unpersist()
    return table_rows
