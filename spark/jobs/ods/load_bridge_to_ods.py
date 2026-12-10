"""Initial load: the three bridge files -> ods.skill, ods.role, ods.bridge_rules (raw, all text)."""
import argparse

from common.load_file_into_ods_table import load_file_into_ods_table
from common.ods_tables import ODS_LOADS
from common.session import get_spark

parser = argparse.ArgumentParser()
parser.add_argument("--mode", choices=["initial", "incremental"], default="initial")
args = parser.parse_args()
if args.mode != "initial":
    raise SystemExit("Only --mode initial exists for the bridge files (they are a full reload).")

spark = get_spark("load_bridge_to_ods")
for table in ("skill", "role", "bridge_rules"):
    load_file_into_ods_table(spark, ODS_LOADS[table], table)
spark.stop()
