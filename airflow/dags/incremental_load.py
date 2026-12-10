"""incremental_load: adds the jobs of the last scraper run. Run it by hand (schedule=None; set a schedule here later).

    scraper writes data/jobs_latest.csv (only the jobs of its last run)
        │
  check_new_jobs_in_file ── no job that is not in ODS yet? ──► stop: "no new data"
        ▼
  load_new_jobs_to_ods                  ADD rows to ods.obt_job (links that are already there are skipped)
        ▼
  check_new_rows_in_ods ── nothing above the watermark? ──► stop: "no new data"
        ▼
  load_new_jobs_to_stg                  ODS rows with run_id > ops.watermark(jobs, ods_to_stg) are cleaned and ADDED
        ▼
  load_new_job_dims_to_stg ─► load_new_job_helpers_to_stg ─► check_stg_rows_count_match ─► dbt_test_stg
        ▼
  move_watermark_ods_to_stg
        ▼
  load_new_job_dims_to_dwh              new dimension rows only (left anti join); new rows get the next key
        ▼
  load_new_job_facts_to_dwh             new jobs only into fact_job_post and fact_job_skill; fact_program_role built again
        ▼
  load_skill_gap_to_dwh                 a new snapshot (older snapshots stay)
        ▼
  check_dwh_rows_count_match ─► dbt_run_mart ─► dbt_test_dwh ─► move_watermark_stg_to_dwh

STOP the streaming job first (docker compose stop stream-ingest): it writes ODS, STG and the DWH too, and the watermarks
below would be moved by two programs. check_stream_is_stopped stops the DAG when the job still runs.
(Jobs that the streaming job already took are in ODS; the same links in jobs_latest.csv are skipped.)

Nothing is deleted. A step that is repeated after a failure adds nothing twice (the watermark moves only after a step and
its checks succeeded, and rows are added only when their key is not there yet).
Universities and the bridge (skills, roles, rules) do not change in this DAG.
"""
from datetime import datetime

from airflow.decorators import dag, task

INCREMENTAL_JOBS = "/opt/jobpulse/spark/jobs/incremental"
DWH_JOBS = "/opt/jobpulse/spark/jobs/dwh"
SUBMIT = "/opt/jobpulse/spark/bin/submit.sh"
DBT_DIR = "/opt/jobpulse/dbt"
DAG_ID = "incremental_load"


def _run_id():
    from airflow.operators.python import get_current_context

    return get_current_context()["run_id"]


@dag(dag_id=DAG_ID, start_date=datetime(2026, 1, 1), schedule=None, catchup=False,
     max_active_tasks=1, tags=["incremental"])
def incremental_load():

    @task
    def check_stream_is_stopped():
        """The streaming job moves the same watermarks and writes the same tables: the two must not run together."""
        from airflow.exceptions import AirflowFailException
        from common import stream_heartbeat

        if stream_heartbeat.is_alive():
            raise AirflowFailException("The streaming job (stream-ingest) is running. Stop it first: docker compose stop stream-ingest "
                                       "(wait one minute, then run this DAG again). Start it again when this DAG is done.")
        print("The streaming job is not running.")

    # ---------------- is there anything new? ----------------
    @task.short_circuit
    def check_new_jobs_in_file() -> bool:
        """False (the DAG stops here, the run is not a failure) when jobs_latest.csv has no job that is not in ODS yet.
        Plain Python: it takes a second and Spark is not started for nothing."""
        import os

        import psycopg2
        from common import config, postgres_sql
        from common.dwh_loading import schema_of
        from common.file_vs_ods import compare_file_with_ods

        path = config.landing_file("jobs_latest")
        ods = schema_of("ods")
        conn = psycopg2.connect(host=os.environ["PG_HOST"], port=int(os.environ.get("PG_INTERNAL_PORT", "5432")),
                                dbname=os.environ["DB_ODS"], user=os.environ["PG_USER"], password=os.environ["PG_PASSWORD"])

        def in_ods(links):
            with conn.cursor() as cur:
                cur.execute(f"SELECT btrim(link) FROM {ods}.obt_job WHERE btrim(link) = ANY(%s)", (links,))
                return {r[0] for r in cur.fetchall()}

        try:
            result = compare_file_with_ods(path, in_ods)
        finally:
            conn.close()
        print(f"{os.path.basename(path)}: {result['rows']} row(s), {result['unique']} different link(s): "
              f"{result['new']} NEW, {result['already_in_ods']} already in ODS, {result['without_key']} without a link.")
        if result["new"] == 0:
            reason = "the file is empty" if result["rows"] == 0 else "every job of the file is already in ODS"
            print(f"No new data: {reason}. The DAG stops here.")
            postgres_sql.log_run(DAG_ID, _run_id(), "check_new_jobs_in_file", "skipped", result["rows"], 0, f"no new data: {reason}")
            return False
        return True

    @task.short_circuit
    def check_new_rows_in_ods() -> bool:
        """False when no ODS row is above the watermark (for example the same file was loaded twice)."""
        from common import postgres_sql
        from common.dwh_loading import schema_of

        watermark = postgres_sql.get_watermark("jobs", "ods_to_stg").replace("'", "''")
        new = postgres_sql.count_rows("ods", schema_of("ods"), "obt_job", f"coalesce(run_id, '') > '{watermark}'")
        if new == 0:
            print("No new data: every job in ODS was already processed. The DAG stops here.")
            postgres_sql.log_run(DAG_ID, _run_id(), "check_new_rows_in_ods", "skipped", 0, 0, "no new data: nothing above the watermark")
            return False
        print(f"{new} new job(s) in ODS to process.")
        return True

    # ---------------- ODS ----------------
    @task.bash
    def load_new_jobs_to_ods() -> str:
        return f"{SUBMIT} {INCREMENTAL_JOBS}/load_new_jobs_to_ods.py"

    # ---------------- STG ----------------
    @task.bash
    def load_new_jobs_to_stg() -> str:
        return f"{SUBMIT} {INCREMENTAL_JOBS}/load_new_jobs_to_stg.py"

    @task.bash
    def load_new_job_dims_to_stg() -> str:
        return f"{SUBMIT} {INCREMENTAL_JOBS}/load_new_job_dims_to_stg.py"

    @task.bash
    def load_new_job_helpers_to_stg() -> str:
        return f"{SUBMIT} {INCREMENTAL_JOBS}/load_new_job_helpers_to_stg.py"

    @task.bash
    def dictionary_coverage() -> str:
        return "python /opt/jobpulse/spark/tools/dictionary_coverage.py --top 50"

    @task
    def check_stg_rows_count_match():
        from airflow.exceptions import AirflowFailException
        from common.check_layer_counts import stg_count_problems

        problems = stg_count_problems()
        if problems:
            raise AirflowFailException("Rows were lost between ODS and STG: " + " | ".join(problems))
        print("Every ODS row is in STG or was removed on purpose.")

    @task.bash
    def dbt_test_stg() -> str:
        return f"cd {DBT_DIR} && dbt test --target stg --select tag:stg --profiles-dir {DBT_DIR}"

    @task
    def move_watermark_ods_to_stg():
        """STG is done and checked: from now on only ODS rows above this run_id are new."""
        from common import postgres_sql
        from common.dwh_loading import schema_of

        last = postgres_sql.max_value("ods", schema_of("ods"), "obt_job", "run_id")
        postgres_sql.set_watermark("jobs", "ods_to_stg", last)
        postgres_sql.log_run(DAG_ID, _run_id(), "move_watermark_ods_to_stg", "success", message=f"ods_to_stg = {last}")
        print(f"Watermark jobs / ods_to_stg = {last}")

    # ---------------- DWH ----------------
    @task.bash
    def load_new_job_dims_to_dwh() -> str:
        return f"{SUBMIT} {INCREMENTAL_JOBS}/load_new_job_dims_to_dwh.py"

    @task.bash
    def load_new_job_facts_to_dwh() -> str:
        return f"{SUBMIT} {INCREMENTAL_JOBS}/load_new_job_facts_to_dwh.py"

    @task.bash
    def load_skill_gap_to_dwh() -> str:
        return f"{SUBMIT} {DWH_JOBS}/load_skill_gap_to_dwh.py --mode incremental"

    @task
    def check_dwh_rows_count_match():
        from airflow.exceptions import AirflowFailException
        from common.check_layer_counts import dwh_count_problems

        problems = dwh_count_problems()
        if problems:
            raise AirflowFailException("DWH row counts do not match: " + " | ".join(problems))
        print("DWH row counts match.")

    @task.bash
    def dbt_run_mart() -> str:
        return f"cd {DBT_DIR} && dbt run --target dwh --select tag:mart --profiles-dir {DBT_DIR}"

    @task.bash
    def dbt_test_dwh() -> str:
        return f"cd {DBT_DIR} && dbt test --target dwh --select tag:mart tag:dwh --profiles-dir {DBT_DIR}"

    @task
    def move_watermark_stg_to_dwh():
        from common import postgres_sql
        from common.dwh_loading import schema_of

        last = postgres_sql.max_value("ods", schema_of("ods"), "obt_job", "run_id")
        postgres_sql.set_watermark("jobs", "stg_to_dwh", last)
        jobs = postgres_sql.count_rows("dwh", schema_of("dwh"), "fact_job_post")
        postgres_sql.log_run(DAG_ID, _run_id(), "move_watermark_stg_to_dwh", "success", rows_out=jobs,
                             message=f"stg_to_dwh = {last}")
        print(f"Watermark jobs / stg_to_dwh = {last}. fact_job_post has {jobs} jobs.")

    # ---------------- order ----------------
    (check_stream_is_stopped() >> check_new_jobs_in_file() >> load_new_jobs_to_ods() >> check_new_rows_in_ods()
     >> load_new_jobs_to_stg() >> load_new_job_dims_to_stg() >> load_new_job_helpers_to_stg() >> dictionary_coverage()
     >> check_stg_rows_count_match() >> dbt_test_stg() >> move_watermark_ods_to_stg()
     >> load_new_job_dims_to_dwh() >> load_new_job_facts_to_dwh() >> load_skill_gap_to_dwh()
     >> check_dwh_rows_count_match() >> dbt_run_mart() >> dbt_test_dwh() >> move_watermark_stg_to_dwh())


incremental_load()