"""Incremental STG: clean only the NEW ODS rows (run_id above the watermark) and ADD them. Nothing is deleted.

Every new ODS row is explained:  new_ods_rows = added + already_in_stg + removed_null_key + removed_duplicates
(already_in_stg is not zero only when a step is repeated after a failure: the same link is never added twice.)
"""
from functools import reduce

from pyspark.sql import functions as F

from common import config, postgres_sql
from common.stg_dimensions import read_stg_table


def new_rows_condition(watermark, upper=None):
    """The ODS rows this load must take: run_id above the watermark and, when the DAG froze an upper bound, not above it.
    The bound matters when rows keep arriving in ODS (the Kafka consumer): rows that arrive during the run have a
    larger run_id, so they are left for the next run instead of being skipped by the watermark."""
    condition = "coalesce(run_id, '') > '" + watermark.replace("'", "''") + "'"
    if upper:
        condition += " AND " + upper_condition(upper)
    return condition


def upper_condition(upper):
    return "coalesce(run_id, '') <= '" + upper.replace("'", "''") + "'"


def load_new_ods_rows_into_stg_table(spark, ods_table, stg_table, clean, key, watermark, upper=None):
    schemas = config.settings()["schemas"]
    ods_name, stg_name = f"{schemas['ods']}.{ods_table}", f"{schemas['stg']}.{stg_table}"
    condition = new_rows_condition(watermark, upper)
    print(f"STG INCREMENTAL {stg_name} <- {ods_name} where {condition}")

    # ods_rows of the audit = the ODS rows up to the bound, so the check that runs later sees the same number
    # even when more rows have arrived in ODS since
    ods_total = postgres_sql.count_rows("ods", schemas["ods"], ods_table, upper_condition(upper) if upper else None)
    new_in_ods = postgres_sql.count_rows("ods", schemas["ods"], ods_table, condition)
    raw = (spark.read.format("jdbc").options(**config.jdbc("ods"))
                .option("dbtable", f"(SELECT * FROM {ods_name} WHERE {condition}) t").load()
                .drop("_ingested_at", "_source_file").cache())
   
    read_rows = raw.count()
    if read_rows != new_in_ods:
        raise RuntimeError(f"{ods_name}: SELECT count(*) gives {new_in_ods} new rows but Spark read {read_rows}")

    result = clean(raw)
    cleaned = result.df.cache()
    existing = read_stg_table(spark, stg_table).select(key)
    added_df = cleaned.join(existing, key, "left_anti").cache()
    added = added_df.count()
    already = cleaned.count() - added
    explained = added + already + result.removed_null_key + result.removed_duplicates
    print(f"STG INCREMENTAL {stg_name}: new_ods_rows={read_rows} added={added} already_in_stg={already} "
          f"removed_null_key={result.removed_null_key} removed_duplicates={result.removed_duplicates}")
    if result.conflicting_duplicates:
        print(f"STG INCREMENTAL {stg_name}: WARNING {result.conflicting_duplicates} key(s) had duplicate rows that DIFFER.")
    if result.cast_failures:
        print(f"STG INCREMENTAL {stg_name}: WARNING values that could not be converted (set to NULL): {result.cast_failures}")
    if read_rows != explained:
        raise RuntimeError(f"{stg_name}: NOT loaded. {read_rows} new ODS rows but {explained} are explained")

    table_columns = postgres_sql.table_columns("stg", schemas["stg"], stg_table)
    if set(added_df.columns) != set(table_columns):
        raise RuntimeError(f"{stg_name}: NOT loaded. columns differ. Only in the data: {sorted(set(added_df.columns) - set(table_columns))}. "
                           f"Only in the table: {sorted(set(table_columns) - set(added_df.columns))}")
    before = postgres_sql.count_rows("stg", schemas["stg"], stg_table)
    if added:
        (added_df.select(*table_columns).coalesce(1).write.format("jdbc").options(**config.jdbc("stg"))
                 .option("dbtable", stg_name).option("batchsize", 1000).mode("append").save())
    after = postgres_sql.count_rows("stg", schemas["stg"], stg_table)
    if after != before + added:
        raise RuntimeError(f"{stg_name}: had {before} rows, added {added}, but now has {after}")

    # keep stg.load_audit true for the whole table (the Airflow check reads it). A repeated step adds nothing (added = 0).
    audit = {a["stg_table"]: a for a in postgres_sql.read_load_audit("stg", schemas["stg"])}.get(stg_table)
    if audit is None:
        raise RuntimeError(f"stg.load_audit has no row for {stg_table}: run the initial load first")
    first_time = added > 0
    postgres_sql.record_load_audit(
        "stg", schemas["stg"], stg_table, ods_table, ods_total,
        audit["removed_null_key"] + (result.removed_null_key if first_time else 0),
        audit["removed_duplicates"] + (result.removed_duplicates if first_time else 0), after, audit["keep_where"])
    print(f"STG INCREMENTAL {stg_name}: OK table_rows {before} -> {after}")
    return {"new_ods_rows": read_rows, "added": added}


def append_new_dimension(spark, df, table, natural):
    """Adds the rows of df whose natural values are not in the STG dimension yet (NULL-safe). Existing rows stay."""
    schema = config.settings()["schemas"]["stg"]
    name = f"{schema}.{table}"
    existing = read_stg_table(spark, table).select(*natural)
    condition = reduce(lambda a, b: a & b, [F.col(f"n.{c}").eqNullSafe(F.col(f"e.{c}")) for c in natural])
    new = df.alias("n").join(existing.alias("e"), condition, "left_anti").cache()
    added = new.count()
    before = postgres_sql.count_rows("stg", schema, table)
    if added:
        columns = postgres_sql.table_columns("stg", schema, table)
        (new.select(*columns).coalesce(1).write.format("jdbc").options(**config.jdbc("stg"))
            .option("dbtable", name).option("batchsize", 1000).mode("append").save())
    after = postgres_sql.count_rows("stg", schema, table)
    if after != before + added:
        raise RuntimeError(f"{name}: had {before} rows, added {added}, but now has {after}")
    print(f"STG DIMS {name}: OK added={added} rows {before} -> {after}")
    new.unpersist()
    return added
