"""Initial load: universities_one_big_table.csv -> ods.obt_university (raw, all text)."""
import argparse

from common.load_file_into_ods_table import load_file_into_ods_table
from common.ods_tables import ODS_LOADS
from common.session import get_spark

parser = argparse.ArgumentParser()
parser.add_argument("--mode", choices=["initial", "incremental"], default="initial")
args = parser.parse_args()
if args.mode != "initial":
    raise SystemExit("Only --mode initial exists for the universities file (it is a full reload).")

spark = get_spark("load_universities_to_ods")
table = "obt_university"
load_file_into_ods_table(spark, ODS_LOADS[table], table)
spark.stop()
