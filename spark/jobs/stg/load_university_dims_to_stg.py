"""STG dimensions that come from stg.obt_university: university, faculty, program, course, term."""
from common.load_ods_table_into_stg_table import parse_initial_mode
from common.session import get_spark
from common.stg_dimensions import load_dimension, read_stg_table, university_dimensions

if __name__ == "__main__":
    parse_initial_mode()
    spark = get_spark("load_university_dims_to_stg")
    courses = read_stg_table(spark, "obt_university").cache()
    for table, df in university_dimensions(courses).items():
        load_dimension(df, table)
    spark.stop()
