"""ODS -> STG for the new jobs only: the ODS rows with run_id above the watermark (ops.watermark jobs / ods_to_stg)
are cleaned and ADDED to stg.obt_job.
--upper RUN_ID (optional): do not take rows above this run_id.
The work is done by common/incremental_steps.py (the streaming job calls the same function)."""
import argparse

from common.incremental_steps import jobs_to_stg
from common.session import get_spark

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--upper", default=None)
    upper = parser.parse_args().upper
    spark = get_spark("load_new_jobs_to_stg")
    jobs_to_stg(spark, upper)
    spark.stop()
