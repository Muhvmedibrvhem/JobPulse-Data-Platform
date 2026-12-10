"""file_vs_ods: what is new in a landing file compared with what ODS already has. Plain Python (no Spark), so a DAG task can
run it in a second and stop the run before Spark is started.
"""
import csv
import sys


def compare_file_with_ods(path, existing_in_ods, key="link", chunk=1000):
    """existing_in_ods(keys) -> the set of those keys that are already in the ODS table.
    Returns {rows, unique, without_key, new, already_in_ods}. rows = the data rows of the file."""
    csv.field_size_limit(min(sys.maxsize, 2 ** 31 - 1))
    rows, without_key, keys = 0, 0, []
    with open(path, newline="", encoding="utf-8-sig") as f:
        for row in csv.DictReader(f):
            rows += 1
            value = (row.get(key) or "").strip()
            if value:
                keys.append(value)
            else:
                without_key += 1
    unique = list(dict.fromkeys(keys))
    present = set()
    for i in range(0, len(unique), chunk):
        present |= set(existing_in_ods(unique[i:i + chunk]))
    already = sum(1 for k in unique if k in present)
    return {"rows": rows, "unique": len(unique), "without_key": without_key,
            "new": len(unique) - already, "already_in_ods": already}