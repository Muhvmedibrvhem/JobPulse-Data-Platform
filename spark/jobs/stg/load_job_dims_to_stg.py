"""STG dimensions that come from stg.obt_job: job, company, location, applicant level, salary terms, work, date."""
from common.load_ods_table_into_stg_table import parse_initial_mode
from common.session import get_spark
from common.stg_dimensions import job_dimensions, load_dimension, read_stg_table

if __name__ == "__main__":
    parse_initial_mode()
    spark = get_spark("load_job_dims_to_stg")
    jobs = read_stg_table(spark, "obt_job").cache()
    for table, df in job_dimensions(jobs).items():
        load_dimension(df, table)
    spark.stop()
