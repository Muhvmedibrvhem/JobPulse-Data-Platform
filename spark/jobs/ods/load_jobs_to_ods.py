"""Jobs file -> ods.obt_job (raw, all text).

--mode initial      empty the table, then load the whole main file (jobs_one_big_table.csv)   [built]
--mode incremental  not used here: incremental_load uses spark/jobs/incremental/load_new_jobs_to_ods.py
"""
import argparse

from common.load_file_into_ods_table import load_file_into_ods_table
from common.ods_tables import ODS_LOADS
from common.session import get_spark

parser = argparse.ArgumentParser()
parser.add_argument("--mode", choices=["initial", "incremental"], default="initial")
args = parser.parse_args()
if args.mode != "initial":
    raise SystemExit("--mode incremental does not exist here: the incremental load uses spark/jobs/incremental/load_new_jobs_to_ods.py.")

spark = get_spark("load_jobs_to_ods")
table = "obt_job"
load_file_into_ods_table(spark, ODS_LOADS[table], table)
spark.stop()
