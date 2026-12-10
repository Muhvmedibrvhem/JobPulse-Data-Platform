"""Which landing file goes into which ODS table. One place, used by the load jobs and by the DAG's count summary.

    ODS table name -> key of the file in config/settings.yaml (section "landing")
"""
ODS_LOADS = {
    "obt_job": "jobs_main",
    "obt_university": "universities",
    "skill": "bridge_skills",
    "role": "bridge_roles",
    "bridge_rules": "bridge_rules",
}

# Columns that the pipeline adds to every ODS table (they are not in the CSV files)
ODS_METADATA_COLUMNS = ("_ingested_at", "_source_file")
