"""Plain SQL on Postgres (Spark's JDBC writer can only append or overwrite, so TRUNCATE, row counts and
column lists are done here with psycopg2, on the driver)."""
import psycopg2
from psycopg2 import sql

from common import config


def _connect(layer):
    return psycopg2.connect(**config.pg_connect_args(layer))


def truncate_table(layer, schema, table):
    with _connect(layer) as con, con.cursor() as cur:
        cur.execute(sql.SQL("TRUNCATE TABLE {}.{}").format(sql.Identifier(schema), sql.Identifier(table)))


def count_rows(layer, schema, table, where=None):
    """Rows in a table. `where` is a SQL condition written in our own code (never user input)."""
    query = sql.SQL("SELECT count(*) FROM {}.{}").format(sql.Identifier(schema), sql.Identifier(table))
    if where:
        query = query + sql.SQL(" WHERE ") + sql.SQL(where)
    with _connect(layer) as con, con.cursor() as cur:
        cur.execute(query)
        return cur.fetchone()[0]


def delete_rows(layer, schema, table, where):
    """DELETE ... WHERE (used for dimensions: the Unknown row, key -1, must stay). `where` comes from our own code."""
    query = sql.SQL("DELETE FROM {}.{} WHERE ").format(sql.Identifier(schema), sql.Identifier(table)) + sql.SQL(where)
    with _connect(layer) as con, con.cursor() as cur:
        cur.execute(query)


def table_columns(layer, schema, table):
    """Column names of a table, in table order."""
    with _connect(layer) as con, con.cursor() as cur:
        cur.execute("SELECT column_name FROM information_schema.columns "
                    "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position", (schema, table))
        return [r[0] for r in cur.fetchall()]

def reset_identity(layer, schema, table, column):
    """Next generated key = 1 again (dimensions are reloaded from scratch, so a reload gives the same keys)."""
    query = sql.SQL("ALTER TABLE {}.{} ALTER COLUMN {} RESTART WITH 1").format(
        sql.Identifier(schema), sql.Identifier(table), sql.Identifier(column))
    with _connect(layer) as con, con.cursor() as cur:
        cur.execute(query)


def record_load_audit(layer, schema, stg_table, ods_table, ods_rows, removed_null_key, removed_duplicates, stg_rows,
                      keep_where=None):
    """One row per STG load: the numbers the load proved. The Airflow task check_stg_row_counts and a dbt test read it."""
    with _connect(layer) as con, con.cursor() as cur:
        cur.execute(sql.SQL(
            "CREATE TABLE IF NOT EXISTS {}.load_audit (stg_table TEXT PRIMARY KEY, ods_table TEXT NOT NULL, "
            "ods_rows INT NOT NULL, removed_null_key INT NOT NULL, removed_duplicates INT NOT NULL, "
            "stg_rows INT NOT NULL, keep_where TEXT, loaded_at TIMESTAMP NOT NULL DEFAULT now())"
        ).format(sql.Identifier(schema)))
        cur.execute(sql.SQL(
            "INSERT INTO {}.load_audit (stg_table, ods_table, ods_rows, removed_null_key, removed_duplicates, stg_rows, keep_where) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT (stg_table) DO UPDATE SET ods_table = EXCLUDED.ods_table, "
            "ods_rows = EXCLUDED.ods_rows, removed_null_key = EXCLUDED.removed_null_key, "
            "removed_duplicates = EXCLUDED.removed_duplicates, stg_rows = EXCLUDED.stg_rows, "
            "keep_where = EXCLUDED.keep_where, loaded_at = now()").format(sql.Identifier(schema)),
            (stg_table, ods_table, ods_rows, removed_null_key, removed_duplicates, stg_rows, keep_where))


def read_load_audit(layer, schema):
    with _connect(layer) as con, con.cursor() as cur:
        cur.execute(sql.SQL("SELECT stg_table, ods_table, ods_rows, removed_null_key, removed_duplicates, stg_rows, "
                            "keep_where FROM {}.load_audit ORDER BY stg_table").format(sql.Identifier(schema)))
        names = [d[0] for d in cur.description]
        return [dict(zip(names, row)) for row in cur.fetchall()]

def truncate_tables(layer, schema, tables):
    """Empty several tables in one statement and restart their identity keys (used for the facts: nothing points at them)."""
    names = sql.SQL(", ").join(sql.SQL("{}.{}").format(sql.Identifier(schema), sql.Identifier(t)) for t in tables)
    with _connect(layer) as con, con.cursor() as cur:
        cur.execute(sql.SQL("TRUNCATE TABLE {} RESTART IDENTITY").format(names))


def sync_identity(layer, schema, table, column):
    """After rows were inserted WITH their keys, move the identity counter past the largest key
    (so the next generated key does not collide). Does nothing for a column that has no identity."""
    full = f"{schema}.{table}"
    with _connect(layer) as con, con.cursor() as cur:
        cur.execute("SELECT pg_get_serial_sequence(%s, %s)", (full, column))
        sequence = cur.fetchone()[0]
        if sequence:
            cur.execute(sql.SQL("SELECT setval(%s, GREATEST((SELECT COALESCE(MAX({}), 0) FROM {}.{}), 1))").format(
                sql.Identifier(column), sql.Identifier(schema), sql.Identifier(table)), (sequence,))


# ---- control tables (ops.watermark, ops.pipeline_run). They live in the ODS database. ----
def get_watermark(pipeline, layer):
    """Last run_id that a step has processed ('' = nothing yet, smaller than any real run_id)."""
    with _connect("ods") as con, con.cursor() as cur:
        cur.execute("SELECT last_run_id FROM ops.watermark WHERE pipeline = %s AND layer = %s", (pipeline, layer))
        row = cur.fetchone()
        if row is None:
            raise RuntimeError(f"ops.watermark has no row for ({pipeline}, {layer})")
        return row[0]


def set_watermark(pipeline, layer, run_id, force=False):
    """Moves the watermark forward only. force=True (the initial load) sets it even when that moves it back."""
    condition = "" if force else " AND last_run_id < %s"
    params = (run_id, pipeline, layer) + (() if force else (run_id,))
    with _connect("ods") as con, con.cursor() as cur:
        cur.execute("UPDATE ops.watermark SET last_run_id = %s, updated_at = now() "
                    "WHERE pipeline = %s AND layer = %s" + condition, params)


def max_value(layer, schema, table, column):
    query = sql.SQL("SELECT max({}) FROM {}.{}").format(sql.Identifier(column), sql.Identifier(schema), sql.Identifier(table))
    with _connect(layer) as con, con.cursor() as cur:
        cur.execute(query)
        return cur.fetchone()[0]


def log_run(dag_id, dag_run_id, task_id, status, rows_in=None, rows_out=None, message=None):
    """One finished row in ops.pipeline_run."""
    with _connect("ods") as con, con.cursor() as cur:
        cur.execute("INSERT INTO ops.pipeline_run (dag_id, dag_run_id, task_id, finished_at, status, rows_in, rows_out, message) "
                    "VALUES (%s, %s, %s, now(), %s, %s, %s, %s)",
                    (dag_id, dag_run_id, task_id, status, rows_in, rows_out, message))            