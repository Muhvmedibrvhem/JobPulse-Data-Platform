"""Initial load: ods.role -> stg.dim_role (cleaned; the Unknown row, key -1, stays)."""
from common.load_ods_table_into_stg_table import load_ods_table_into_stg_table, parse_initial_mode
from common.session import get_spark
from common.stg_cleaning import clean_role

parse_initial_mode()
spark = get_spark("load_role_to_stg")
load_ods_table_into_stg_table(spark, "role", "dim_role", clean_role, keep_where="role_key = -1")
spark.stop()
