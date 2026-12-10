"""Incremental DWH: add only the NEW dimension rows (a value of STG that the DWH dimension does not have yet gets the
next key) and append only the NEW fact rows. "New" = a left anti join. Nothing is deleted, no key changes."""
from pyspark.sql import functions as F

from common import postgres_sql
from common.dwh_loading import (DIM_KEYS, FACT_KEYS, NATURAL_KEYS, STG_WHERE, dimension_columns, read_table, schema_of,
                                stg_dimension, write_rows)


def copy_new_dimension_rows(spark, table):
    key, stg, dwh = DIM_KEYS[table], schema_of("stg"), schema_of("dwh")
    natural = NATURAL_KEYS[table]
    source = stg_dimension(spark, table)
    have = read_table(spark, "dwh", table).where(f"{key} <> -1").select(*natural)
    same = F.expr(" AND ".join(f"n.{c} <=> e.{c}" for c in natural))  # NULL-safe equality
    new = source.alias("n").join(have.alias("e"), same, "left_anti").cache()
    added = new.count()
    if added:
        write_rows(new, "dwh", table, dimension_columns(spark, table, new), natural)
    in_stg = postgres_sql.count_rows("stg", stg, table, STG_WHERE.get(table))
    in_dwh = postgres_sql.count_rows("dwh", dwh, table, f"{key} <> -1")
    if in_stg != in_dwh:
        raise RuntimeError(f"{table}: {in_stg} rows in STG but {in_dwh} in DWH after adding {added} new rows")
    print(f"DWH DIMS dwh.{table}: OK added={added} rows={in_dwh}")
    new.unpersist()
    return added


def append_fact(df, table):
    """Appends the rows of df (already only the new ones). Returns (added rows, rows in the table)."""
    key, dwh = FACT_KEYS[table], schema_of("dwh")
    df = df.cache()
    added = df.count()
    before = postgres_sql.count_rows("dwh", dwh, table)
    if added:
        columns = [c for c in postgres_sql.table_columns("dwh", dwh, table) if c != key]
        write_rows(df, "dwh", table, columns, columns)
    after = postgres_sql.count_rows("dwh", dwh, table)
    if after != before + added:
        raise RuntimeError(f"dwh.{table}: had {before} rows, added {added}, but now has {after}")
    print(f"DWH FACTS dwh.{table}: OK added={added} rows {before} -> {after}")
    df.unpersist()
    return added, after
