"""Shared pieces of the DWH loads: reading a table of any layer, building one dimension from STG, writing a fact.
No pyspark import here, so the Airflow tasks (plain Python) can import DIM_KEYS too.

The surrogate keys are made HERE (IDENTITY of the DWH tables). STG holds the distinct cleaned values only."""
from common import config, postgres_sql

# the 14 dimensions and their key column
DIM_KEYS = {
    "dim_job": "job_key", "dim_company": "company_key", "dim_location": "location_key",
    "dim_applicant_level": "applicant_key", "dim_salary_terms": "salary_key", "dim_work": "work_key",
    "dim_date": "date_key", "dim_skill": "skill_key", "dim_role": "role_key",
    "dim_university": "university_key", "dim_faculty": "faculty_key", "dim_program": "program_key",
    "dim_course": "course_key", "dim_term": "term_key",
}
# the columns (DWH names) that identify a row of the dimension. A value in STG that is not there yet gets a new key.
NATURAL_KEYS = {
    "dim_job": ["link"],
    "dim_company": ["company", "company_link", "logo"],
    "dim_location": ["full_location"],
    "dim_applicant_level": ["education_level", "exp_level", "experience_band"],
    "dim_salary_terms": ["salary_hidden", "salary_currency", "salary_period"],
    "dim_work": ["work_types", "workplace"],
    "dim_date": ["date_key"],
    "dim_skill": ["skill_key"],
    "dim_role": ["role_key"],
    "dim_university": ["university"],
    "dim_faculty": ["faculty", "degree_level", "duration_years"],
    "dim_program": ["program_key"],
    "dim_course": ["course_code", "course_name", "course_description", "description_source",
                   "prerequisite_code", "code_prefix"],
    "dim_term": ["year_level", "semester"],
}
# the key comes with the data (not generated): skill_id, role_id, program_id, the date as YYYYMMDD
DATA_KEYS = {"dim_role", "dim_program", "dim_date", "dim_skill"}
# DWH column -> Spark SQL expression over the STG columns, for the columns that STG does not have under that name
FROM_STG = {
    "dim_program": {"program_key": "program_id"},
    "dim_date": {"date_key": "year(full_date) * 10000 + month(full_date) * 100 + day(full_date)"},
}
# rows of the STG table that are NOT dimension rows (the two bridge dimensions of STG still hold an Unknown row)
STG_WHERE = {"dim_skill": "skill_key <> -1", "dim_role": "role_key <> -1"}

JOB_DIMS = ["dim_job", "dim_company", "dim_location", "dim_applicant_level", "dim_salary_terms", "dim_work",
            "dim_date", "dim_skill", "dim_role"]
UNIVERSITY_DIMS = ["dim_university", "dim_faculty", "dim_program", "dim_course", "dim_term"]
FACTS = ["fact_job_post", "fact_job_skill", "fact_program_course", "fact_course_skill", "fact_program_role",
         "fact_skill_gap"]
FACT_KEYS = {"fact_job_post": "job_post_id", "fact_job_skill": "job_skill_key",
             "fact_program_course": "program_course_id", "fact_course_skill": "course_skill_key",
             "fact_program_role": "program_role_key", "fact_skill_gap": "skill_gap_key"}


def schema_of(layer):
    return config.settings()["schemas"].get(layer, layer)


def read_table(spark, layer, table):
    return (spark.read.format("jdbc").options(**config.jdbc(layer))
                 .option("dbtable", f"{schema_of(layer)}.{table}").load())


def write_rows(df, layer, table, columns, sort_by):
    """Append rows (one partition, sorted, so a reload gives the same generated keys)."""
    (df.select(*columns).coalesce(1).sortWithinPartitions(*sort_by).write.format("jdbc")
       .options(**config.jdbc(layer)).option("dbtable", f"{schema_of(layer)}.{table}")
       .option("batchsize", 1000).mode("append").save())


def stg_dimension(spark, table):
    """The STG rows of a dimension, with the columns the DWH table needs (key columns of the data included).
    A key that Postgres generates is not here: the DWH table makes it."""
    source = read_table(spark, "stg", table)
    if table in STG_WHERE:
        source = source.where(STG_WHERE[table])
    derived = [f"{expression} AS {column}" for column, expression in FROM_STG.get(table, {}).items()]
    if derived:
        source = source.selectExpr("*", *derived)
    return source


def dimension_columns(spark, table, source):
    """Columns to write into the DWH table: all of them, except the key that Postgres generates."""
    key = DIM_KEYS[table]
    columns = [c for c in postgres_sql.table_columns("dwh", schema_of("dwh"), table) if table in DATA_KEYS or c != key]
    missing = [c for c in columns if c not in source.columns]
    if missing:
        raise RuntimeError(f"{table}: the STG table has no column for {missing} (STG has {sorted(source.columns)})")
    return columns


def copy_dimension(spark, table):
    """Initial load of one dimension: STG -> DWH. The rows (not the Unknown row, key -1) are replaced, the keys start
    again at 1 and are given in the order of the natural columns, so a reload gives the same keys.
    Checks the count on both sides."""
    key, stg, dwh = DIM_KEYS[table], schema_of("stg"), schema_of("dwh")
    source = stg_dimension(spark, table).cache()
    rows = source.count()
    in_stg = postgres_sql.count_rows("stg", stg, table, STG_WHERE.get(table))
    if rows != in_stg:
        raise RuntimeError(f"{table}: SELECT count(*) gives {in_stg} but Spark read {rows}")
    columns = dimension_columns(spark, table, source)
    postgres_sql.delete_rows("dwh", dwh, table, f"{key} <> -1")
    if table not in DATA_KEYS:
        postgres_sql.reset_identity("dwh", dwh, table, key)
    write_rows(source, "dwh", table, columns, NATURAL_KEYS[table])
    in_dwh = postgres_sql.count_rows("dwh", dwh, table, f"{key} <> -1")
    if in_dwh != rows:
        raise RuntimeError(f"{table}: wrote {rows} rows but the DWH table has {in_dwh}")
    print(f"DWH DIMS dwh.{table}: OK rows={in_dwh} (stg rows={in_stg})")
    source.unpersist()


def load_fact(df, table, expected_rows=None):
    """Empty the fact, write it, count it. expected_rows: the count it must have (None = only the count of df)."""
    key, dwh = FACT_KEYS[table], schema_of("dwh")
    df = df.cache()
    rows = df.count()
    if expected_rows is not None and rows != expected_rows:
        raise RuntimeError(f"dwh.{table}: built {rows} rows but expected {expected_rows}. NOT loaded.")
    postgres_sql.truncate_tables("dwh", dwh, [table])
    columns = [c for c in postgres_sql.table_columns("dwh", dwh, table) if c != key]
    write_rows(df, "dwh", table, columns, columns)
    in_table = postgres_sql.count_rows("dwh", dwh, table)
    if in_table != rows:
        raise RuntimeError(f"dwh.{table}: wrote {rows} rows but the table has {in_table}")
    print(f"DWH FACTS dwh.{table}: OK rows={in_table}")
    df.unpersist()
    return in_table
