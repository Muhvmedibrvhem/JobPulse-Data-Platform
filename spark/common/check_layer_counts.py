"""The row-count checks of the STG and DWH layers, as functions that return the problems found (an empty list = fine).
Plain Python (no Spark), used by the Airflow check tasks."""
from common import postgres_sql
from common.dwh_loading import DIM_KEYS, STG_WHERE, schema_of

STG_LOADED_TABLES = ["dim_skill", "dim_role", "bridge_rules", "obt_university", "obt_job"]


def stg_count_problems(upper=None):
    """Every ODS row is in STG or was removed on purpose, and the STG tables have the rows that were written.
    upper: run_id bound of the stream DAG. ODS rows above it (they arrived after the load started) are not counted."""
    ods, stg = schema_of("ods"), schema_of("stg")
    audit = {a["stg_table"]: a for a in postgres_sql.read_load_audit("stg", stg)}
    problems = [f"{t}: no load recorded" for t in STG_LOADED_TABLES if t not in audit]
    for table, a in audit.items():
        bound = None
        if upper and a["ods_table"] == "obt_job":   # only this ODS table has a run_id
            bound = "coalesce(run_id, '') <= '" + upper.replace("'", "''") + "'"
        ods_now = postgres_sql.count_rows("ods", ods, a["ods_table"], bound)
        where = f"NOT ({a['keep_where']})" if a["keep_where"] else None
        stg_now = postgres_sql.count_rows("stg", stg, table, where)
        explained = a["stg_rows"] + a["removed_null_key"] + a["removed_duplicates"]
        print(f"{a['ods_table']} -> {table}: ods_now={ods_now} ods_at_load={a['ods_rows']} stg_now={stg_now} "
              f"stg_at_load={a['stg_rows']} removed_null_key={a['removed_null_key']} removed_duplicates={a['removed_duplicates']}")
        if ods_now != a["ods_rows"] or ods_now != explained:
            problems.append(f"{table}: {ods_now} ODS rows but {explained} explained (stg + removed)")
        if stg_now != a["stg_rows"]:
            problems.append(f"{table}: loaded {a['stg_rows']} rows but the table has {stg_now}")
    return problems


def dwh_count_problems():
    """Every STG dimension row is in the DWH, and every fact has the rows its STG source says it must have."""
    stg, dwh = schema_of("stg"), schema_of("dwh")
    n = postgres_sql.count_rows
    problems = []
    for table, key in DIM_KEYS.items():
        in_stg, in_dwh = n("stg", stg, table, STG_WHERE.get(table)), n("dwh", dwh, table, f"{key} <> -1")
        print(f"{table}: stg={in_stg} dwh={in_dwh}")
        if in_stg != in_dwh:
            problems.append(f"{table}: {in_stg} rows in STG but {in_dwh} in DWH")
    expected = {
        "fact_job_post": n("stg", stg, "obt_job"),
        "fact_job_skill": n("stg", stg, "job_skills"),
        "fact_program_course": n("stg", stg, "obt_university"),
        "fact_program_role": n("dwh", dwh, "dim_program", "program_key > 0") * n("dwh", dwh, "dim_role", "role_key > 0"),
    }
    for table, rows in expected.items():
        in_dwh = n("dwh", dwh, table)
        print(f"{table}: expected={rows} dwh={in_dwh}")
        if rows != in_dwh:
            problems.append(f"{table}: expected {rows} rows but the table has {in_dwh}")
    for table in ("fact_course_skill", "fact_skill_gap"):
        in_dwh = n("dwh", dwh, table)
        print(f"{table}: dwh={in_dwh}")
        if in_dwh == 0:
            problems.append(f"{table} is empty")
    return problems
