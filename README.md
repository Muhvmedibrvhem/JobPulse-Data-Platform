# JobPulse

**JobPulse compares what Egyptian FCI curricula teach (54 programs) with what Wuzzuf tech jobs ask for.**
The result is a skill-gap table per program and role (`mart.mart_skill_gap`) that a Power BI dashboard reads.

![System design](docs/system_design.png)

| | |
|---|---|
| **Data** | Wuzzuf job postings (scraper) + university course catalogs (CSV) + a skills / roles dictionary |
| **Pipeline** | ODS (raw) → STG (clean) → DWH (14 dimensions, 6 facts) → dbt mart views → Power BI |
| **Two ways in** | Batch (files, two manual DAGs) and live (scraper → API → Kafka → Spark Structured Streaming) |
| **Stack** | Docker Compose · PostgreSQL 16 · Apache Spark 3.5 · Apache Airflow 2.10 · dbt · Kafka · FastAPI |

---

## Contents

1. [How it works](#how-it-works)
2. [Run it on your machine (from download to first result)](#run-it-on-your-machine)
3. [Daily use](#daily-use)
4. [Where to look (URLs, ports, databases)](#where-to-look)
5. [How a job travels (live path)](#how-a-job-travels-live-path)
6. [Configuration](#configuration)
7. [Project layout](#project-layout)
8. [Troubleshooting](#troubleshooting)
9. [Known limitations](#known-limitations)

---

## How it works

```
                 ┌──────────────────────── batch (files) ────────────────────────┐
 CSV files ─────►│ initial_load        everything from scratch (ODS, STG, DWH, mart, watermarks)
 (data/)         │ incremental_load    the jobs of jobs_latest.csv (ODS → STG → DWH, mart)
                 └────────────────────────────────────────────────────────────────┘
                 ┌──────────────────────── live (one click) ─────────────────────┐
 scrape_and_stream  runs the scraper; every job it reads goes at once:
   scraper ─► API (FastAPI) ─► Kafka ─► stream-ingest (Spark Structured Streaming) ─► ODS ─► STG ─► DWH
   (jobs the API cannot take wait in data/outbox and are sent in the next run)
   the DAG waits until every job is in the DWH, then runs dbt once (mart + tests) and ends with Success
                 └────────────────────────────────────────────────────────────────┘
```

| Layer | Database / schema | What it holds |
|---|---|---|
| ODS | `jobpulse_ods.ods` | raw text, as it came (`obt_job`, `obt_university`, bridge files) |
| STG | `jobpulse_stg.stg` | cleaned and typed data, helper tables (`job_role`, `job_skills`, `course_skills`), `load_audit` |
| DWH | `jobpulse_dwh.dwh` | 14 dimensions (key -1 = Unknown) and 6 facts |
| Mart | `jobpulse_dwh.mart` | views for the dashboard, built by dbt |
| Ops | `jobpulse_ods.ops` | `watermark` (how far each step has got), `pipeline_run` |

### Data flow

How the data moves from the source files to the warehouse (the bridge rules are used by the matching and by `fact_program_role`; their arrows are left out).

![Data flow](docs/dataflow.png)

### Data model

![Data model](docs/data_model.png)

**The three Airflow DAGs**

| DAG | What it does | When to run it |
|---|---|---|
| `initial_load` | Empties and rebuilds ODS, STG, DWH and the mart from the files in `data/`; ends by setting the watermarks | Once at the start, or to rebuild everything |
| `incremental_load` | Adds only the new jobs of `jobs_latest.csv` (ODS → STG → DWH → mart) | When you have a new jobs file |
| `scrape_and_stream` | Runs the scraper and streams every job live to the DWH, then builds the mart | The normal "get new jobs now" button |

Airflow only orchestrates (it starts things and checks the result); Spark moves the data.

---

## Run it on your machine

### What you need

- **Windows 10/11 with Docker Desktop** (WSL2 backend) — or Linux/macOS with Docker Compose v2.
- **Git**.
- **About 16 GB of RAM** (Spark, Airflow, Kafka and Postgres run together; lower `SPARK_*` values in `.env` for less).
- **Free ports:** 5433, 8000, 8082, 8088, 8090, 29092 (all can be changed in `.env`).
- A few GB of free disk space.

### Step 1 — Download the project

```powershell
git clone https://github.com/Muhvmedibrvhem/JobPulse-Data-Platform.git
cd JobPulse-Data-Platform
```

### Step 2 — Create your `.env`

`.env` holds everything that differs between machines (passwords, ports, keys). It is never committed.

```powershell
Copy-Item .env.example .env        # Linux/macOS:  cp .env.example .env
```

Open `.env` and set at least:

| Key | What to put |
|---|---|
| `PG_PASSWORD` | any password for the Postgres user |
| `AIRFLOW_DB_PASSWORD` | any password (letters and digits, no quotes) |
| `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` | the login you will use in the Airflow web page |
| `AIRFLOW_FERNET_KEY` and `AIRFLOW_SECRET_KEY` | two generated keys (next block) |
| `STREAM_API_KEY` | any text; the scraper sends it to the API |
| `PG_PORT`, `AIRFLOW_PORT` | change only if the default port is already used on your PC |

Generate the two Airflow keys (this uses Docker, so you do not need Python installed):

```powershell
docker run --rm python:3.12-slim python -c "import base64,os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
docker run --rm python:3.12-slim python -c "import secrets; print(secrets.token_hex(24))"
```

The first line is `AIRFLOW_FERNET_KEY`, the second is `AIRFLOW_SECRET_KEY`. Letters and digits only for passwords, no quotes.

### Step 3 — Check the input files in `data/`

`DATA_DIR` (default `./data`) is mounted inside the containers as `/data`. The repo already contains the input files
(names are set in `config/settings.yaml`), so after the clone there is nothing to copy:

| File | Used by |
|---|---|
| `bridge_skills.csv`, `bridge_roles.csv`, `bridge_rules.csv` | the skills / roles dictionary |
| `universities_one_big_table.csv` | the course catalogs |
| `jobs_one_big_table.csv` | `initial_load` (all jobs collected so far) |
| `jobs_latest.csv` | `incremental_load` (the newest jobs; the scraper overwrites it on every run) |

If you want to start with your own jobs, replace `jobs_one_big_table.csv` before the initial load.
The scraper and the pipeline also create `data/jobs/`, `data/outbox/`, `data/reports/` and `data/wuzzuf_runs.csv`; git ignores them.

### Step 4 — Build and start everything

```powershell
docker compose up -d --build
docker compose ps
```

The first build takes several minutes. When it is done, `docker compose ps` should show the services `Up`
(`healthy` for Postgres and Kafka). Two of them are expected to stop by themselves:

- `jobpulse_airflow_init` and `jobpulse_kafka_init` run once (create the Airflow user, create the Kafka topics) and exit.
- `jobpulse_stream_ingest` stops at this point because the watermarks are still empty. That is normal; you start it in Step 6.

### Step 5 — Run `initial_load`

1. Open Airflow: `http://localhost:8082` (or your `AIRFLOW_PORT`) and log in with the user from `.env`.
2. DAGs start **paused**. Switch the toggle of `initial_load` on.
3. Click **Trigger DAG** (the play button) and wait until the run is **Success** (green). It ends with the task
   `set_initial_watermarks`.

If a task turns red, click it and open **Logs**; every check task prints a table of what it compared.

### Step 6 — Start the streaming job

```powershell
docker compose up -d stream-ingest
docker compose logs -f stream-ingest
```

Wait about a minute until you see `Reading jobpulse.jobs.raw`, then press `Ctrl+C` (the job keeps running).

### Step 7 — Get live jobs

In Airflow, switch on `scrape_and_stream` and trigger it. Watch the jobs move:

```powershell
docker compose logs -f stream-ingest
```

The DAG ends with Success after every job is in the DWH and the dbt mart and tests have run.

### Step 8 — See the result

- Connect any SQL client (DBeaver, pgAdmin, Power BI) to `localhost`, port `PG_PORT` (default 5433), database `jobpulse_dwh`,
  user `PG_USER`, password `PG_PASSWORD`.
- The dashboard tables are the views in the schema **`mart`**; start with `mart.mart_skill_gap`
  (filter `is_latest_snapshot = true`, and hide soft skills with `is_soft = false`).

---

## Daily use

| I want to | Do |
|---|---|
| scrape and load new jobs, live | trigger `scrape_and_stream` (needs `stream-ingest` running) |
| load a jobs file I already have | `docker compose stop stream-ingest`, wait a minute, trigger `incremental_load`, then `docker compose up -d stream-ingest` |
| rebuild everything | `docker compose stop stream-ingest`, trigger `initial_load`, then `docker compose up -d stream-ingest` |
| stop the project (keep the data) | `docker compose stop` |
| start it again | `docker compose up -d` |
| start over, even Kafka and the databases | `docker compose down -v`, **delete the folder `.stream_state`**, then follow the steps again from Step 4 |

**Why the rules:** `stream-ingest` writes ODS, STG and the DWH all the time, so `initial_load` and `incremental_load`
must not run while it runs. They check a heartbeat file of the streaming job and stop with a message if it is alive.
`scrape_and_stream` does the opposite: it stops if the streaming job is **not** running.
`.stream_state/checkpoint` holds the Kafka offsets the streaming job has read; after `down -v` Kafka starts empty,
and old offsets would make the job skip the new jobs.

---

## Where to look

| What | Address |
|---|---|
| Airflow | `http://localhost:8082` (`AIRFLOW_PORT`) |
| Spark master UI | `http://localhost:8090` (`SPARK_UI_PORT`) |
| Kafka UI (topics and messages) | `http://localhost:8088` (`KAFKA_UI_PORT`) |
| Jobs API health check | `http://localhost:8000/health` (`STREAM_API_PORT`) |
| PostgreSQL | `localhost:5433` (`PG_PORT`), databases `jobpulse_ods`, `jobpulse_stg`, `jobpulse_dwh` |

Docker services: `postgres`, `spark-master`, `spark-worker`, `airflow-init`, `airflow-web`, `airflow-scheduler`,
`kafka`, `kafka-init`, `kafka-ui`, `stream-api`, `stream-ingest` (container names are `jobpulse_<service>`).

---

## How a job travels (live path)

1. The scraper reads a job page and POSTs the job to `stream-api` (`/jobs`). A job whose page was not read is not sent (retried next run).
2. The API checks the job (link and title) and puts it on the Kafka topic `jobpulse.jobs.raw`; invalid ones are refused with 422.
   If the API is down, the job waits in `data/outbox` and is sent in the next run.
3. `stream-ingest` reads micro-batches (every 5 s): invalid messages go to `jobpulse.jobs.dlq`, valid ones are added to
   `ods.obt_job` in one transaction (a link that is already in ODS is skipped).
4. After each batch the same code as `incremental_load` runs in the same Spark session: ODS → STG (rows above the watermark
   `ods_to_stg`), then STG → DWH (only rows that are not there yet, by a left anti join). Every step is repeatable, so a failure is simply tried again (3 times).
5. `scrape_and_stream` waits until every job of the run is in `dwh.fact_job_post`, then runs `dbt run` (mart) and `dbt test`.

**Checks on the way:** row counts file ↔ ODS, ODS ↔ STG (`stg.load_audit`), STG ↔ DWH, and the dbt tests
(`dbt/tests`, `mart.yml`, `sources_*.yml`).

---

## Configuration

| File | What goes in it |
|---|---|
| `.env` (not committed, copy from `.env.example`) | everything that differs between machines: passwords, ports, folders, versions, memory, `STREAM_API_KEY` |
| `config/settings.yaml` | settings that are the same for everyone: database and schema names, file names, cleaning rules |
| `scraper/scraper_config.yaml` | the scraper (searches, filters, waits). Its `streaming` section is replaced by the DAG inside Airflow |

---

## Project layout

```
docker-compose.yml          all services
.env.example                copy to .env
config/settings.yaml        project settings
data/                       input files (bridge files, universities) and the files the scraper makes
postgres/init/              run once, when the Postgres volume is created (databases, ODS, STG, DWH; lib/ = shared dimension DDL)
postgres/checks/            queries to check the result
spark/common/               the code of the loads (config, cleaning, matching, steps, checks, stream_pipeline, stream_heartbeat)
spark/jobs/{ods,stg,dwh}    initial load jobs
spark/jobs/incremental/     incremental load jobs (thin wrappers of common/incremental_steps.py)
spark/jobs/streaming/       stream_jobs_to_dwh.py, the streaming job
spark/bin/submit.sh         how every Spark job is launched
airflow/dags/               initial_load, incremental_load, scrape_and_stream
dbt/                        marts (models/mart) and tests (tests/stg, tests/dwh)
streaming/                  the jobs API (FastAPI)
scraper/                    the Wuzzuf scraper, api_sender.py (live sending), its README and SCRAPER_FLOW.md
```

---

## Troubleshooting

| Problem | What to do |
|---|---|
| `docker compose up` says a variable is not set | open `.env`: a required key is empty or missing (compare with `.env.example`) |
| A port is already in use | change the port in `.env` (`PG_PORT`, `AIRFLOW_PORT`, ...), then `docker compose up -d` |
| `stream-ingest` is not running after the first start | expected: run `initial_load` first, then `docker compose up -d stream-ingest` |
| `initial_load` / `incremental_load` stops at `check_stream_is_stopped` | the streaming job is still alive: `docker compose stop stream-ingest`, wait a minute, run the DAG again |
| `scrape_and_stream` stops at `check_stream_is_ready` | start the API and the streaming job: `docker compose up -d stream-api kafka stream-ingest`, wait a minute |
| `initial_load` fails at `check_ods_rows_count_match` | a file in `data/` is missing or empty; the task log shows the counts of every file |
| `check_stg_rows_count_match` fails after you edited ODS by hand | the audit is stale: clear `load_new_jobs_to_stg` with **Downstream** so it runs again |
| `stream-ingest` stopped for good | docker leaves it stopped after 5 failures in a row: `docker compose logs stream-ingest --tail 100`, fix, then `docker compose up -d stream-ingest` |
| Changes in `postgres/init/*.sql` have no effect | init scripts run only when the Postgres volume is created: `docker compose down -v` (deletes all data), delete `.stream_state`, start again |
| Shell scripts fail inside a container (`bad interpreter`) | save `.sh` and `.sql` files with LF line endings (`.gitattributes` does this for git) |

---

## Known limitations

- **Scale:** each batch rebuilds `job_role` and `job_skills` for all jobs and recomputes `fact_program_role` and `fact_skill_gap`.
  This is fine for hundreds of jobs (one batch takes about 35–60 s); it would need incremental matching for tens of thousands.
- **Two ways in:** file loads (`incremental_load`) and the stream both write ODS. ODS keeps the first copy of a link. A row loaded from a file
  with a `run_id` older than the watermark would never reach STG; load files in the order the scraper made them.
- A job is stored once: if Wuzzuf changes it later (applicants count, expiry), the first copy stays.
- Soft skills are in the dictionary but are ignored in the program/role fit (`domain = 'soft'`); the dashboard can hide them with `is_soft`.
- 12 jobs have no role and some match several roles (the longest title keyword wins); `STG HELPERS job_role` prints the numbers in the log.
- 305 course rows have no semester in the source data.
- The `tags` column of the jobs is kept but not used.
- Weak aliases only count with other evidence (rule in `stg_matching.py`).
- The scraper runs inside the Airflow image (Python 3.8, pandas 2.0.3 pinned). Time zone for run ids: Africa/Cairo.
