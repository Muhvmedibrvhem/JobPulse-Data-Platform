"""Initial load: ods.obt_job -> stg.obt_job (cleaned and typed)."""
from common.load_ods_table_into_stg_table import load_ods_table_into_stg_table, parse_initial_mode
from common.session import get_spark
from common.stg_cleaning import clean_jobs

parse_initial_mode()
spark = get_spark("load_jobs_to_stg")
load_ods_table_into_stg_table(spark, "obt_job", "obt_job", clean_jobs)
spark.stop()
