"""DWH dimensions of the university side (copied from STG with the same keys): university, faculty, program, course, term."""
from common.dwh_loading import UNIVERSITY_DIMS, copy_dimension
from common.load_ods_table_into_stg_table import parse_initial_mode
from common.session import get_spark

if __name__ == "__main__":
    parse_initial_mode()
    spark = get_spark("load_university_dims_to_dwh")
    for table in UNIVERSITY_DIMS:
        copy_dimension(spark, table)
    spark.stop()