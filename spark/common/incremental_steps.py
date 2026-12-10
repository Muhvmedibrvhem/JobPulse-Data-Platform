"""The incremental steps of the jobs side, as functions that take a Spark session.

The scripts in spark/jobs/incremental (and load_skill_gap_to_dwh) call these functions, so the batch DAG (incremental_load)
and the streaming job (stream_jobs_to_dwh) run exactly the same code. The streaming job keeps ONE session open and calls
them after every micro-batch, so no step pays for starting Spark.

ODS -> STG:   jobs_to_stg, job_dims_to_stg, job_helpers_to_stg
STG -> DWH:   job_dims_to_dwh, job_facts_to_dwh, skill_gap_to_dwh
"""
from common import dwh_facts, postgres_sql
from common.dwh_incremental import append_fact, copy_new_dimension_rows
from common.dwh_loading import FACT_KEYS, load_fact, read_table, schema_of, write_rows
from common.stg_cleaning import clean_jobs
from common.stg_dimensions import job_dimensions, read_stg_table
from common.stg_incremental import append_new_dimension, load_new_ods_rows_into_stg_table
from common.stg_io import replace_table, rows_of
from common.stg_matching import job_role, job_skills, rule_number

# STG dimension -> natural columns that identify a row
STG_JOB_DIMS = {
    "dim_job": ["link"],
    "dim_company": ["company", "company_link", "logo"],
    "dim_location": ["full_location"],
    "dim_applicant_level": ["education_level", "exp_level", "experience_band"],
    "dim_salary_terms": ["salary_hidden", "salary_currency", "salary_period"],
    "dim_work": ["work_types", "workplace"],
    "dim_date": ["full_date"],
}
DWH_JOB_DIMS = ["dim_job", "dim_company", "dim_location", "dim_applicant_level", "dim_salary_terms", "dim_work", "dim_date"]
FACTS_READ_BY_PROGRAM_ROLE = ["fact_job_post", "fact_job_skill", "fact_program_course", "fact_course_skill"]


def jobs_to_stg(spark, upper=None):
    """The ODS rows with run_id above the watermark (and, when upper is given, not above it) are cleaned and ADDED to stg.obt_job."""
    watermark = postgres_sql.get_watermark("jobs", "ods_to_stg")
    if not watermark:
        raise RuntimeError("ops.watermark (jobs, ods_to_stg) is empty: the initial load has not set it. "
                           "Set it once: UPDATE ops.watermark SET last_run_id = (SELECT max(run_id) FROM ods.obt_job) "
                           "WHERE pipeline = 'jobs';")
    load_new_ods_rows_into_stg_table(spark, "obt_job", "obt_job", clean_jobs, "link", watermark, upper)


def job_dims_to_stg(spark):
    """STG dimensions of the jobs side: ADD the rows that are not there yet (new company, new location, new date...)."""
    jobs = read_stg_table(spark, "obt_job").cache()
    try:
        dims = job_dimensions(jobs)
        for table, natural in STG_JOB_DIMS.items():
            append_new_dimension(spark, dims[table], table, natural)
    finally:
        jobs.unpersist()


def job_helpers_to_stg(spark):
    """job_role and job_skills are built again for all jobs. course_skills is not touched: the universities do not change."""
    rules = rows_of(spark, "bridge_rules")
    skills, roles = rows_of(spark, "dim_skill"), rows_of(spark, "dim_role")
    jobs = rows_of(spark, "dim_job")
    found, without_role, multi = job_role(jobs, roles)
    print(f"STG HELPERS job_role: {without_role} job(s) without a role, {multi} job(s) matched more than one role")
    replace_table(spark, "job_role", found, "job_link string, role_id int")
    replace_table(spark, "job_skills", job_skills(jobs, skills, rules),
                  "job_link string, skill_id int, match_strength double", "match_strength")


def job_dims_to_dwh(spark):
    """DWH dimensions of the jobs side: copy only the NEW rows from STG (same keys). skill and role do not change."""
    for table in DWH_JOB_DIMS:
        copy_new_dimension_rows(spark, table)


def job_facts_to_dwh(spark):
    """fact_job_post and fact_job_skill ADD only the jobs that are not in the fact yet (left anti join on the keys).
    fact_program_role is built again (its numbers depend on ALL jobs; one row per program and role)."""
    dwh_facts.register_sources(spark)
    dwh_facts.register(spark, "dwh", ["fact_job_post", "fact_job_skill"])

    new_posts = spark.sql(f"SELECT q.* FROM ({dwh_facts.JOB_POST}) q "
                          f"LEFT ANTI JOIN dwh_fact_job_post e ON e.job_key = q.job_key")
    append_fact(new_posts, "fact_job_post")
    new_skills = spark.sql(f"SELECT s.* FROM ({dwh_facts.JOB_SKILL}) s "
                           f"LEFT ANTI JOIN dwh_fact_job_skill e ON e.job_key = s.job_key AND e.skill_key = s.skill_key")
    append_fact(new_skills, "fact_job_skill")

    # every job of STG must now have its row in the fact
    in_stg = postgres_sql.count_rows("stg", schema_of("stg"), "obt_job")
    in_dwh = postgres_sql.count_rows("dwh", schema_of("dwh"), "fact_job_post")
    if in_stg != in_dwh:
        raise RuntimeError(f"stg.obt_job has {in_stg} jobs but dwh.fact_job_post has {in_dwh}")

    dwh_facts.register(spark, "dwh", FACTS_READ_BY_PROGRAM_ROLE)  # read again: they have new rows
    rules = [r.asDict() for r in read_table(spark, "stg", "bridge_rules").collect()]
    minimum = int(rule_number(rules, "parameter", "min_jobs_per_role", 8))
    n_programs = spark.sql("SELECT count(*) FROM dwh_dim_program WHERE program_key > 0").first()[0]
    n_roles = spark.sql("SELECT count(*) FROM dwh_dim_role WHERE role_key > 0").first()[0]
    load_fact(dwh_facts.program_role(spark, minimum), "fact_program_role", n_programs * n_roles)


def skill_gap_to_dwh(spark):
    """fact_skill_gap: the last DWH fact (the one the dashboard reads). Needs the other five facts.
    The snapshot of the latest scraped_date_key is computed again and replaces the one of the same day."""
    dwh_facts.register(spark, "dwh", ["fact_job_post", "fact_job_skill", "fact_program_course", "fact_course_skill",
                                      "fact_program_role"])
    snapshot = spark.sql("SELECT max(scraped_date_key) FROM dwh_fact_job_post").first()[0]
    if snapshot is None or snapshot < 0:
        raise RuntimeError("fact_job_post has no scraped date, so there is no snapshot to compute the gap on.")
    rules = [r.asDict() for r in read_table(spark, "stg", "bridge_rules").collect()]
    minimum = int(rule_number(rules, "parameter", "min_jobs_per_role", 8))
    gap = dwh_facts.skill_gap(spark, snapshot, minimum).cache()
    try:
        rows = gap.count()

        schema, table = schema_of("dwh"), "fact_skill_gap"
        postgres_sql.delete_rows("dwh", schema, table, f"snapshot_date_key = {int(snapshot)}")  # same snapshot again: replace it
        columns = [c for c in postgres_sql.table_columns("dwh", schema, table) if c != FACT_KEYS[table]]
        write_rows(gap, "dwh", table, columns, columns)
        in_table = postgres_sql.count_rows("dwh", schema, table, f"snapshot_date_key = {int(snapshot)}")
        if in_table != rows:
            raise RuntimeError(f"dwh.{table}: wrote {rows} rows but the table has {in_table} for snapshot {snapshot}")
        print(f"DWH FACTS dwh.{table}: OK rows={in_table} snapshot_date_key={snapshot}")
    finally:
        gap.unpersist()
