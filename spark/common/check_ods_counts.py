"""Row counts of the landing files and of the ODS tables, and the comparison between them.
Done from outside Spark: files are counted by Python's csv module, tables by SELECT count(*)."""
import psycopg2

from common import config
from common.ods_tables import ODS_LOADS
from common.read_csv_files import count_records_with_python


def count_files_and_tables():
    """{'ods.skill': {'file': 'bridge_skills.csv', 'file_rows': 290, 'table_rows': 290}, ...} for every ODS table."""
    schema = config.settings()["schemas"]["ods"]
    counts = {}
    with psycopg2.connect(**config.pg_connect_args("ods")) as con, con.cursor() as cur:
        for table, landing_key in ODS_LOADS.items():
            path = config.landing_file(landing_key)
            file_rows, _, _ = count_records_with_python(path)
            cur.execute(f'SELECT count(*) FROM "{schema}"."{table}"')
            counts[f"{schema}.{table}"] = {"file": path.rsplit("/", 1)[-1],
                                           "file_rows": file_rows, "table_rows": cur.fetchone()[0]}
    return counts


def tables_with_different_counts(counts):
    """Names of the tables whose row count differs from their file's row count (or is zero)."""
    return [name for name, c in counts.items()
            if c["file_rows"] != c["table_rows"] or c["file_rows"] == 0]


def print_counts(counts):
    differ = set(tables_with_different_counts(counts))
    print(f"{'ODS table':<24}{'file':<34}{'file rows':>10}{'table rows':>12}  result")
    for name, c in counts.items():
        print(f"{name:<24}{c['file']:<34}{c['file_rows']:>10}{c['table_rows']:>12}  "
              f"{'MISMATCH' if name in differ else 'OK'}")
