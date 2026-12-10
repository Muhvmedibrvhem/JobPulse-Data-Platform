"""Initial load: ods.skill -> stg.dim_skill (cleaned; the Unknown row, key -1, stays)."""
from common.load_ods_table_into_stg_table import load_ods_table_into_stg_table, parse_initial_mode
from common.session import get_spark
from common.stg_cleaning import clean_skill

parse_initial_mode()
spark = get_spark("load_skill_to_stg")
load_ods_table_into_stg_table(spark, "skill", "dim_skill", clean_skill, keep_where="skill_key = -1")
spark.stop()
