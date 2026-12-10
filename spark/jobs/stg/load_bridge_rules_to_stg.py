"""Initial load: ods.bridge_rules -> stg.bridge_rules (cleaned)."""
from common.load_ods_table_into_stg_table import load_ods_table_into_stg_table, parse_initial_mode
from common.session import get_spark
from common.stg_cleaning import clean_bridge_rules

parse_initial_mode()
spark = get_spark("load_bridge_rules_to_stg")
load_ods_table_into_stg_table(spark, "bridge_rules", "bridge_rules", clean_bridge_rules)
spark.stop()
