"""DWH dimensions of the jobs side: copy only the NEW rows from STG (same keys). skill and role do not change.
The work is done by common/incremental_steps.py (the streaming job calls the same function)."""
from common.incremental_steps import job_dims_to_dwh
from common.session import get_spark

if __name__ == "__main__":
    spark = get_spark("load_new_job_dims_to_dwh")
    job_dims_to_dwh(spark)
    spark.stop()
