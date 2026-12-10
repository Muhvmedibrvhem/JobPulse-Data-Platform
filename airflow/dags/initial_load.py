"""initial_load: builds everything from scratch. Run it by hand (no schedule).

Builds everything: ODS, STG, DWH, the row-count checks, the dbt tests, the mart views, and at the end the two watermarks
that the streaming job and incremental_load start from.

STOP the streaming job first (docker compose stop stream-ingest): it writes STG and the DWH too, and this DAG empties them.
check_stream_is_stopped stops the DAG when the job still runs. When the DAG is done:  docker compose up -d stream-ingest
(after a reset with "docker compose down -v" also delete the folder .stream_state, see README).

  3 ODS loads ──► check_ods_rows_count_match ──┬─► load_skill_to_stg ───────────┐
                                               ├─► load_role_to_stg ────────────┤
                                               ├─► load_bridge_rules_to_stg ────┤
                                               ├─► load_university_to_stg ──► load_university_dims_to_stg ─┤
                                               └─► load_jobs_to_stg ────────► load_job_dims_to_stg ────────┤
                                                                                                           ▼
        dbt_test_stg ◄── check_stg_rows_count_match ◄── load_helper_tables_to_stg ◄────────────────────────┘

check_ods_rows_count_match  every landing file has as many rows as its ODS table, otherwise the DAG stops
check_stg_rows_count_match  every ODS row is in STG or was removed on purpose (no key, duplicate), and the STG
                            tables still have the rows that were written, otherwise the DAG stops
dbt_test_stg                dbt built-in and singular tests on the STG tables

Style: TaskFlow API. "@task.bash" = the function returns a shell command; "@task" = the function is Python.
The function name is the task name. max_active_tasks=1 runs one task at a time.
"""
from datetime import datetime

from airflow.decorators import dag, task

ODS_JOBS = "/opt/jobpulse/spark/jobs/ods"
STG_JOBS = "/opt/jobpulse/spark/jobs/stg"
SUBMIT = "/opt/jobpulse/spark/bin/submit.sh"
DBT_DIR = "/opt/jobpulse/dbt"
DWH_JOBS = "/opt/jobpulse/spark/jobs/dwh"
STG_LOADED_TABLES = ["dim_skill", "dim_role", "bridge_rules", "obt_university", "obt_job"]


@dag(dag_id="initial_load", start_date=datetime(2026, 1, 1), schedule=None, catchup=False,
     max_active_tasks=1, tags=["initial"])
def initial_load():

    @task
    def check_stream_is_stopped():
        """The streaming job writes ODS, STG and the DWH. This DAG empties them, so the two must not run together."""
        from airflow.exceptions import AirflowFailException
        from common import stream_heartbeat

        if stream_heartbeat.is_alive():
            raise AirflowFailException("The streaming job (stream-ingest) is running. Stop it first: docker compose stop stream-ingest "
                                       "(wait one minute, then run this DAG again). Start it again when this DAG is done.")
        print("The streaming job is not running.")

    # ---------------- ODS ----------------
    @task.bash
    def load_bridge_to_ods() -> str:
        return f"{SUBMIT} {ODS_JOBS}/load_bridge_to_ods.py --mode initial"

    @task.bash
    def load_universities_to_ods() -> str:
        return f"{SUBMIT} {ODS_JOBS}/load_universities_to_ods.py --mode initial"

    @task.bash
    def load_jobs_to_ods() -> str:
        return f"{SUBMIT} {ODS_JOBS}/load_jobs_to_ods.py --mode initial"

    @task
    def check_ods_rows_count_match():
        """Counts the rows of every landing file and of its ODS table, and compares them.
        Different -> rows were lost: this task fails (no retry) and every task after it is not run."""
        from airflow.exceptions import AirflowFailException
        from common.check_ods_counts import count_files_and_tables, print_counts, tables_with_different_counts

        counts = count_files_and_tables()
        print_counts(counts)
        differ = tables_with_different_counts(counts)
        if differ:
            raise AirflowFailException(f"Rows were lost (file rows != table rows) in: {differ}. DAG stopped.")
        print("All file row counts equal the ODS table row counts. The DAG continues.")

    # ---------------- STG ----------------
    @task.bash
    def load_skill_to_stg() -> str:
        return f"{SUBMIT} {STG_JOBS}/load_skill_to_stg.py --mode initial"

    @task.bash
    def load_role_to_stg() -> str:
        return f"{SUBMIT} {STG_JOBS}/load_role_to_stg.py --mode initial"

    @task.bash
    def load_bridge_rules_to_stg() -> str:
        return f"{SUBMIT} {STG_JOBS}/load_bridge_rules_to_stg.py --mode initial"

    @task.bash
    def load_university_to_stg() -> str:
        return f"{SUBMIT} {STG_JOBS}/load_university_to_stg.py --mode initial"

    @task.bash
    def load_jobs_to_stg() -> str:
        return f"{SUBMIT} {STG_JOBS}/load_jobs_to_stg.py --mode initial"

    @task.bash
    def load_university_dims_to_stg() -> str:
        return f"{SUBMIT} {STG_JOBS}/load_university_dims_to_stg.py --mode initial"

    @task.bash
    def load_job_dims_to_stg() -> str:
        return f"{SUBMIT} {STG_JOBS}/load_job_dims_to_stg.py --mode initial"

    @task.bash
    def load_helper_tables_to_stg() -> str:
        return f"{SUBMIT} {STG_JOBS}/load_helper_tables_to_stg.py --mode initial"

    @task.bash
    def dictionary_coverage() -> str:
        return "python /opt/jobpulse/spark/tools/dictionary_coverage.py --top 50"

    @task
    def check_stg_rows_count_match():
        """Every ODS row is in STG or was removed on purpose. Uses the numbers the STG load jobs saved in
        stg.load_audit AND counts the live tables again, so a table changed afterwards is found."""
        from airflow.exceptions import AirflowFailException
        from common import config, postgres_sql

        schemas = config.settings()["schemas"]
        audit = {a["stg_table"]: a for a in postgres_sql.read_load_audit("stg", schemas["stg"])}
        problems = [f"{t}: no load recorded" for t in STG_LOADED_TABLES if t not in audit]
        for table, a in audit.items():
            ods_now = postgres_sql.count_rows("ods", schemas["ods"], a["ods_table"])
            where = f"NOT ({a['keep_where']})" if a["keep_where"] else None
            stg_now = postgres_sql.count_rows("stg", schemas["stg"], table, where)
            explained = a["stg_rows"] + a["removed_null_key"] + a["removed_duplicates"]
            print(f"{a['ods_table']} -> {table}: ods_now={ods_now} ods_at_load={a['ods_rows']} stg_now={stg_now} "
                  f"stg_at_load={a['stg_rows']} removed_null_key={a['removed_null_key']} "
                  f"removed_duplicates={a['removed_duplicates']}")
            if ods_now != a["ods_rows"] or ods_now != explained:
                problems.append(f"{table}: {ods_now} ODS rows but {explained} explained (stg + removed)")
            if stg_now != a["stg_rows"]:
                problems.append(f"{table}: loaded {a['stg_rows']} rows but the table has {stg_now}")
        if problems:
            raise AirflowFailException("Rows were lost between ODS and STG: " + " | ".join(problems))
        print("Every ODS row is in STG or was removed on purpose. The DAG continues.")

    @task.bash
    def dbt_test_stg() -> str:
        return f"cd {DBT_DIR} && dbt test --target stg --select tag:stg --profiles-dir {DBT_DIR}"

    # ---------------- DWH ----------------
    @task
    def empty_dwh_facts():
        """The dimensions are loaded again, and the facts point at them (foreign keys), so the facts are emptied first."""
        from common import postgres_sql
        from common.dwh_loading import FACTS, schema_of

        postgres_sql.truncate_tables("dwh", schema_of("dwh"), FACTS)
        print(f"Emptied: {FACTS}")

    @task.bash
    def load_job_dims_to_dwh() -> str:
        return f"{SUBMIT} {DWH_JOBS}/load_job_dims_to_dwh.py --mode initial"

    @task.bash
    def load_university_dims_to_dwh() -> str:
        return f"{SUBMIT} {DWH_JOBS}/load_university_dims_to_dwh.py --mode initial"

    @task.bash
    def load_facts_to_dwh() -> str:
        return f"{SUBMIT} {DWH_JOBS}/load_facts_to_dwh.py --mode initial"

    @task.bash
    def load_skill_gap_to_dwh() -> str:
        return f"{SUBMIT} {DWH_JOBS}/load_skill_gap_to_dwh.py --mode initial"

    @task
    def check_dwh_rows_count_match():
        """Every STG dimension row is in the DWH, and every fact has the rows its STG source says it must have."""
        from airflow.exceptions import AirflowFailException
        from common import postgres_sql
        from common.dwh_loading import DIM_KEYS, STG_WHERE, schema_of

        stg, dwh = schema_of("stg"), schema_of("dwh")
        n = postgres_sql.count_rows
        problems = []
        for table, key in DIM_KEYS.items():
            # STG has no keys: all its rows count (only the two bridge dimensions still hold an Unknown row)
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
        for table in ("fact_course_skill", "fact_skill_gap"):  # no simple expected number: must not be empty
            in_dwh = n("dwh", dwh, table)
            print(f"{table}: dwh={in_dwh}")
            if in_dwh == 0:
                problems.append(f"{table} is empty")
        if problems:
            raise AirflowFailException("DWH row counts do not match: " + " | ".join(problems))
        print("DWH row counts match. The DAG finished.")

    @task.bash
    def dbt_run_mart() -> str:
        return f"cd {DBT_DIR} && dbt run --target dwh --select tag:mart --profiles-dir {DBT_DIR}"

    @task.bash
    def dbt_test_dwh() -> str:
        return f"cd {DBT_DIR} && dbt test --target dwh --select tag:mart tag:dwh --profiles-dir {DBT_DIR}"

    @task
    def set_initial_watermarks():
        """The initial load is done: every job in ODS is processed. From now on only a newer run_id is new.
        force=True: an initial load starts the history again, so the watermark may move back."""
        from common import postgres_sql
        from common.dwh_loading import schema_of

        last = postgres_sql.max_value("ods", schema_of("ods"), "obt_job", "run_id")
        if not last:
            raise RuntimeError("ods.obt_job has no run_id: the watermarks cannot be set")
        postgres_sql.set_watermark("jobs", "ods_to_stg", last, force=True)
        postgres_sql.set_watermark("jobs", "stg_to_dwh", last, force=True)
        print(f"Watermarks set to {last}")

    # ---------------- order ----------------
    ods = [load_bridge_to_ods(), load_universities_to_ods(), load_jobs_to_ods()]
    ods_ok = check_ods_rows_count_match()
    check_stream_is_stopped() >> ods

    skill, role, rules = load_skill_to_stg(), load_role_to_stg(), load_bridge_rules_to_stg()
    university, jobs = load_university_to_stg(), load_jobs_to_stg()
    university_dims, job_dims = load_university_dims_to_stg(), load_job_dims_to_stg()
    helpers = load_helper_tables_to_stg()
    coverage = dictionary_coverage()
    stg_ok = check_stg_rows_count_match()
    stg_tests = dbt_test_stg()

    job_dims_dwh, university_dims_dwh = load_job_dims_to_dwh(), load_university_dims_to_dwh()
    facts, skill_gap = load_facts_to_dwh(), load_skill_gap_to_dwh()

    ods >> ods_ok >> [skill, role, rules, university, jobs]
    university >> university_dims
    jobs >> job_dims
    [skill, role, rules, university_dims, job_dims] >> helpers >> coverage >> stg_ok >> stg_tests
    stg_tests >> empty_dwh_facts() >> [job_dims_dwh, university_dims_dwh] >> facts >> skill_gap \
        >> check_dwh_rows_count_match() >> dbt_run_mart() >> dbt_test_dwh() >> set_initial_watermarks()


initial_load()