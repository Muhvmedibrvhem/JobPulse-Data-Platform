"""Initial load: ods.obt_university -> stg.obt_university (cleaned and typed)."""
from common.load_ods_table_into_stg_table import load_ods_table_into_stg_table, parse_initial_mode
from common.session import get_spark
from common.stg_cleaning import clean_university

parse_initial_mode()
spark = get_spark("load_university_to_stg")
load_ods_table_into_stg_table(spark, "obt_university", "obt_university", clean_university)
spark.stop()
