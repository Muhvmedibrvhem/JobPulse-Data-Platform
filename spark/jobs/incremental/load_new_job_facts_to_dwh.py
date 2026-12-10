"""DWH facts that grow with the jobs:
   fact_job_post, fact_job_skill   ADD only the jobs that are not in the fact yet (left anti join on job_key)
   fact_program_role               built again (its numbers depend on ALL jobs; one row per program and role)
(fact_skill_gap is the next task: it adds a new snapshot. fact_program_course and fact_course_skill do not change.)
The work is done by common/incremental_steps.py (the streaming job calls the same function)."""
from common.incremental_steps import job_facts_to_dwh
from common.session import get_spark

if __name__ == "__main__":
    spark = get_spark("load_new_job_facts_to_dwh")
    job_facts_to_dwh(spark)
    spark.stop()
