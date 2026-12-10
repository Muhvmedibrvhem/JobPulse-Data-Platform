"""fact_skill_gap: the last DWH fact (the one the dashboard reads). Needs the other five facts.
Initial load: the table is empty, so the snapshot of today's data (the latest scraped_date_key) is the only one.
The work is done by common/incremental_steps.py (the streaming job calls the same function)."""
from common.incremental_steps import skill_gap_to_dwh
from common.job_args import parse_mode
from common.session import get_spark

if __name__ == "__main__":
    parse_mode()
    spark = get_spark("load_skill_gap_to_dwh")
    skill_gap_to_dwh(spark)
    spark.stop()
