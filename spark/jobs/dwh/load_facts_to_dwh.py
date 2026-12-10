"""The first five DWH facts: job_post, job_skill, program_course, course_skill, program_role.
(fact_skill_gap is the last task, it reads these five.) The facts are emptied and loaded again."""
from common import dwh_facts, postgres_sql
from common.dwh_loading import load_fact, read_table, schema_of
from common.load_ods_table_into_stg_table import parse_initial_mode
from common.session import get_spark
from common.stg_matching import rule_number


def warn_unknown_keys(spark, table, columns):
    """-1 is allowed when the source value is missing, but it is worth a look."""
    counts = {c: spark.sql(f"SELECT count(*) FROM dwh_{table} WHERE {c} = -1").first()[0] for c in columns}
    shown = {c: n for c, n in counts.items() if n}
    if shown:
        print(f"DWH FACTS dwh.{table}: rows with the Unknown key (-1): {shown}")


if __name__ == "__main__":
    parse_initial_mode()
    spark = get_spark("load_facts_to_dwh")
    dwh_facts.register_sources(spark)

    def rows(table):  # rows of an STG table: what the fact must have
        return postgres_sql.count_rows("stg", schema_of("stg"), table)

    load_fact(spark.sql(dwh_facts.JOB_POST), "fact_job_post", rows("obt_job"))
    load_fact(spark.sql(dwh_facts.JOB_SKILL), "fact_job_skill", rows("job_skills"))
    load_fact(spark.sql(dwh_facts.PROGRAM_COURSE), "fact_program_course", rows("obt_university"))
    load_fact(spark.sql(dwh_facts.COURSE_SKILL), "fact_course_skill")

    # program_role reads the four facts that were just written
    dwh_facts.register(spark, "dwh", ["fact_job_post", "fact_job_skill", "fact_program_course", "fact_course_skill"])
    warn_unknown_keys(spark, "fact_job_post", ["job_key", "role_key", "company_key", "location_key", "salary_key",
                                               "work_key", "applicant_key", "posted_date_key", "expired_date_key"])
    warn_unknown_keys(spark, "fact_program_course", ["university_key", "faculty_key", "term_key", "program_key", "course_key"])
    rules = [r.asDict() for r in read_table(spark, "stg", "bridge_rules").collect()]
    minimum = int(rule_number(rules, "parameter", "min_jobs_per_role", 8))
    n_programs = spark.sql("SELECT count(*) FROM dwh_dim_program WHERE program_key > 0").first()[0]
    n_roles = spark.sql("SELECT count(*) FROM dwh_dim_role WHERE role_key > 0").first()[0]
    load_fact(dwh_facts.program_role(spark, minimum), "fact_program_role", n_programs * n_roles)
    spark.stop()