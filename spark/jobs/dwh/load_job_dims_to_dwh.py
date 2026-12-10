"""DWH dimensions of the jobs side (copied from STG with the same keys): job, company, location, applicant level,
salary terms, work, date, and the two bridge dimensions skill and role."""
from common.dwh_loading import JOB_DIMS, copy_dimension
from common.load_ods_table_into_stg_table import parse_initial_mode
from common.session import get_spark

if __name__ == "__main__":
    parse_initial_mode()
    spark = get_spark("load_job_dims_to_dwh")
    for table in JOB_DIMS:
        copy_dimension(spark, table)
    spark.stop()