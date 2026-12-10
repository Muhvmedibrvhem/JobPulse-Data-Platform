"""scrape_and_stream: one click runs the scraper, and every job it finds goes through the whole pipeline while it is still scraping.

    this DAG                          always running (docker compose services)
    ────────                          ──────────────────────────────────────────
    run_scraper ──► every new job ──► stream-api ─► Kafka ─► stream-ingest (Spark Structured Streaming)
                                                                 ODS ─► STG ─► DWH   (micro-batches, seconds apart)
    wait_for_dwh   waits until every job of the run is in the DWH (and the watermark passed it)
    dbt_test_stg ─► dbt_run_mart ─► dbt_test_dwh      once, at the end
    finish         Success only when the scraper finished well and every job arrived

The DAG itself moves no data: the streaming job does. If the scraper fails, the jobs it already sent are still waited for
and checked, and only then the run is marked failed.

Trigger it by hand (schedule=None). It needs the streaming job running (docker compose up -d stream-ingest).
Do not run initial_load or incremental_load (the file batch) while the streaming job runs: both write STG.
Those two DAGs check this and stop with a message.
"""
import os
from datetime import datetime

from airflow.decorators import dag, task

DAG_ID = "scrape_and_stream"
SCRAPER_DIR = "/opt/jobpulse/scraper"
DATA_DIR = "/data"                              # DATA_DIR of .env, mounted in the Airflow containers
LOGS_DIR = SCRAPER_DIR + "/logs"
OUTBOX_DIR = DATA_DIR + "/outbox"
DBT_DIR = "/opt/jobpulse/dbt"
TIMEZONE = "Africa/Cairo"                       # the time zone the scraper uses for run_id and scraped_at (like on your PC)
STALL_SECONDS = 600                             # wait_for_dwh fails when nothing moved for this long


def _connect(database_env):
    import psycopg2

    return psycopg2.connect(host=os.environ["PG_HOST"], port=int(os.environ.get("PG_INTERNAL_PORT", "5432")),
                            dbname=os.environ[database_env], user=os.environ["PG_USER"], password=os.environ["PG_PASSWORD"])


@dag(dag_id=DAG_ID, start_date=datetime(2026, 1, 1), schedule=None, catchup=False, max_active_runs=1, tags=["stream"])
def scrape_and_stream():

    @task
    def check_stream_is_ready():
        """The API answers, the streaming job is running and the initial load has set the watermarks.
        Otherwise the run would scrape for nothing."""
        import requests
        from airflow.exceptions import AirflowFailException
        from common import postgres_sql, stream_heartbeat

        url = os.environ.get("STREAM_API_URL", "http://stream-api:8000").rstrip("/") + "/health"
        try:
            requests.get(url, timeout=10).raise_for_status()
        except requests.RequestException as error:
            raise AirflowFailException(f"The API does not answer at {url} ({type(error).__name__}). "
                                       f"Start it: docker compose up -d stream-api kafka stream-ingest")
        for layer in ("ods_to_stg", "stg_to_dwh"):
            if not postgres_sql.get_watermark("jobs", layer):
                raise AirflowFailException(f"ops.watermark (jobs, {layer}) is empty: run initial_load first.")
        if not stream_heartbeat.is_alive():
            raise AirflowFailException("The streaming job (stream-ingest) is not running: nobody would move the jobs to the DWH. "
                                       "Start it: docker compose up -d stream-ingest   (wait about a minute, then run this DAG again)")
        print("The API answers, the streaming job is running and the watermarks are set.")

    @task
    def run_scraper():
        """Runs wuzzuf_final.py. The scraper sends each job to the API as soon as its page is read. Its output goes to this log.
        Returns {run_id, exit_code, status, get_details}. A scraper that fails does NOT stop the DAG here: what it
        already sent must still be waited for and checked (finish marks the run failed in the end)."""
        import re
        import subprocess
        import sys

        import yaml
        from airflow.exceptions import AirflowFailException

        with open(f"{SCRAPER_DIR}/scraper_config.yaml", encoding="utf-8") as f:
            cfg = yaml.safe_load(f)
        # Paths and the API address of this container. Everything else (searches, filters, waits) stays as in your file.
        cfg.setdefault("paths", {}).update({"data_dir": DATA_DIR, "logs_dir": LOGS_DIR,
                                            "settings_file": os.environ.get("SETTINGS_FILE", "/opt/jobpulse/config/settings.yaml")})
        cfg["streaming"] = {"enabled": True, "api_url": os.environ.get("STREAM_API_URL", "http://stream-api:8000"),
                            "api_key": os.environ.get("STREAM_API_KEY", ""), "outbox_dir": OUTBOX_DIR,
                            "timeout": 10, "cooldown": 30}
        config_path = "/tmp/scraper_config.airflow.yaml"
        with open(config_path, "w", encoding="utf-8") as f:
            yaml.safe_dump(cfg, f, allow_unicode=True, sort_keys=False)

        env = dict(os.environ, TZ=TIMEZONE, PYTHONUNBUFFERED="1", PYTHONIOENCODING="utf-8")
        process = subprocess.Popen([sys.executable, f"{SCRAPER_DIR}/wuzzuf_final.py", "--config", config_path], cwd=SCRAPER_DIR,
                                   env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8",
                                   errors="replace")
        run_id, status, tail = None, None, []
        for line in process.stdout:
            print(line.rstrip())
            tail = (tail + [line.rstrip()])[-15:]
            match = re.search(r"Run started \| run_id=(\S+)", line)
            if match:
                run_id = match.group(1)
            match = re.search(r"\| Run (SUCCESS|PARTIAL|FAILED|STOPPED) \|", line)
            if match:
                status = match.group(1)
        exit_code = process.wait()
        if run_id is None:
            raise AirflowFailException("The scraper stopped before it started a run (exit code %s). Last lines:\n%s"
                                       % (exit_code, "\n".join(tail)))
        print(f"Scraper run {run_id} ended: exit code {exit_code}, status {status}")
        return {"run_id": run_id, "exit_code": exit_code, "status": status,
                "get_details": bool(cfg.get("search", {}).get("get_details", True))}

    @task
    def wait_for_dwh(scraper):
        """Waits until every job the scraper sent in this run is in the DWH."""
        import glob

        from airflow.exceptions import AirflowFailException
        from common import postgres_sql
        from common.dwh_loading import schema_of
        from common.stream_wait import outbox_links, read_run_links, wait_until_delivered

        files = glob.glob(f"{DATA_DIR}/**/jobs_{scraper['run_id']}.csv", recursive=True)
        links = read_run_links(files, scraper["get_details"])
        waiting, rejected = outbox_links(OUTBOX_DIR)
        undeliverable = set(waiting) | set(rejected)
        links = [link for link in links if link not in undeliverable]
        print(f"{len(files)} run file(s), {len(links)} job(s) to wait for, {len(waiting)} waiting in the outbox, "
              f"{len(rejected)} refused by the API")
        ods, dwh = schema_of("ods"), schema_of("dwh")
        ods_conn, dwh_conn = _connect("DB_ODS"), _connect("DB_DWH")
        ods_conn.autocommit = dwh_conn.autocommit = True      # every poll must see the newest data

        def in_ods(chunk_links):
            found = {}
            with ods_conn.cursor() as cur:
                for i in range(0, len(chunk_links), 1000):
                    cur.execute(f"SELECT link, max(run_id) FROM {ods}.obt_job WHERE link = ANY(%s) GROUP BY link",
                                (chunk_links[i:i + 1000],))
                    found.update(cur.fetchall())
            return found

        def in_dwh(chunk_links):
            present = set()
            with dwh_conn.cursor() as cur:
                for i in range(0, len(chunk_links), 1000):
                    cur.execute(f"SELECT j.link FROM {dwh}.dim_job j JOIN {dwh}.fact_job_post f ON f.job_key = j.job_key "
                                f"WHERE j.link = ANY(%s)", (chunk_links[i:i + 1000],))
                    present.update(r[0] for r in cur.fetchall())
            return present

        try:
            result = wait_until_delivered(links, in_ods, lambda: postgres_sql.get_watermark("jobs", "stg_to_dwh"), in_dwh,
                                          stall_seconds=STALL_SECONDS)
        except (TimeoutError, LookupError) as error:
            raise AirflowFailException(str(error))
        finally:
            ods_conn.close()
            dwh_conn.close()
        print(f"Every job of the run is in the DWH ({result['expected']} job(s)).")
        return {"expected": result["expected"], "waiting_in_outbox": len(waiting), "refused_by_api": len(rejected)}

    @task.bash
    def dbt_test_stg() -> str:
        return f"cd {DBT_DIR} && dbt test --target stg --select tag:stg --profiles-dir {DBT_DIR}"

    @task.bash
    def dbt_run_mart() -> str:
        return f"cd {DBT_DIR} && dbt run --target dwh --select tag:mart --profiles-dir {DBT_DIR}"

    @task.bash
    def dbt_test_dwh() -> str:
        return f"cd {DBT_DIR} && dbt test --target dwh --select tag:mart tag:dwh --profiles-dir {DBT_DIR}"

    @task
    def finish(scraper, delivered):
        """Success only when the scraper ended well and no job was left behind."""
        from airflow.exceptions import AirflowFailException

        problems = []
        if scraper["exit_code"] != 0 or scraper["status"] in ("FAILED", "STOPPED"):
            problems.append(f"the scraper ended with exit code {scraper['exit_code']} and status {scraper['status']}")
        if delivered["waiting_in_outbox"]:
            problems.append(f"{delivered['waiting_in_outbox']} job(s) are waiting in {OUTBOX_DIR} (the API was down): "
                            f"they are sent in the next scraper run")
        if problems:
            raise AirflowFailException("; ".join(problems))
        note = f", {delivered['refused_by_api']} job(s) refused by the API (see {OUTBOX_DIR}/rejected)" if delivered["refused_by_api"] else ""
        print(f"Done: run {scraper['run_id']} ({scraper['status']}), {delivered['expected']} job(s) delivered to the DWH{note}.")

    ready = check_stream_is_ready()
    scraper = run_scraper()
    delivered = wait_for_dwh(scraper)
    ready >> scraper
    delivered >> dbt_test_stg() >> dbt_run_mart() >> dbt_test_dwh() >> finish(scraper, delivered)


scrape_and_stream()
