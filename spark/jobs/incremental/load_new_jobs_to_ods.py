"""jobs_latest.csv (the jobs of the last scraper run) -> ADD the new rows to ods.obt_job. The table is not emptied.
Links that are already in the table are skipped, so loading the same file twice adds nothing."""
from common.ods_append import append_file_into_ods_table
from common.session import get_spark

if __name__ == "__main__":
    spark = get_spark("load_new_jobs_to_ods")
    result = append_file_into_ods_table(spark, "jobs_latest", "obt_job", "link")
    spark.stop()
    # the last line of the task log (after the Spark shutdown messages)
    print(f"=== ODS: {result['new_rows']} new job(s) added to ods.obt_job, {result.get('already_loaded', 0)} already there "
          f"(jobs_latest.csv has {result['csv_rows']} row(s)) ===")