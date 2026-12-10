"""STG dimensions of the jobs side: ADD the rows that are not there yet (new company, new location, new date...).
The rows that exist stay as they are. The keys are made later, in the DWH.
The work is done by common/incremental_steps.py (the streaming job calls the same function)."""
from common.incremental_steps import job_dims_to_stg
from common.session import get_spark

if __name__ == "__main__":
    spark = get_spark("load_new_job_dims_to_stg")
    job_dims_to_stg(spark)
    spark.stop()
