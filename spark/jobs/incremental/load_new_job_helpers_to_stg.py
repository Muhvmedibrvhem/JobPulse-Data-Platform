"""STG helper tables of the jobs side: job_role and job_skills are built again for all jobs (it takes seconds).
course_skills is not touched: the universities do not change.
The work is done by common/incremental_steps.py (the streaming job calls the same function)."""
from common.incremental_steps import job_helpers_to_stg
from common.session import get_spark

if __name__ == "__main__":
    spark = get_spark("load_new_job_helpers_to_stg")
    job_helpers_to_stg(spark)
    spark.stop()
