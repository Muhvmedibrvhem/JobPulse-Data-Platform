"""Reading a landing CSV file two independent ways, so a wrong read is noticed:
  - read_csv_as_text(): Spark reads every column as text (no type guessing, no cleaning: ODS is raw).
  - count_records_with_python(): Python's own csv module counts the records (a second opinion).
Files are UTF-8, usually with a BOM, and text fields may contain line breaks inside quotes."""
import csv
import sys


def read_csv_as_text(spark, path):
    return (spark.read
            .option("header", True)
            .option("multiLine", True)     # a quoted field (job description...) may span several lines
            .option("quote", '"')
            .option("escape", '"')         # "" inside a quoted field means one "
            .option("encoding", "UTF-8")   # the BOM, if any, is dropped by the reader
            .csv(path))                    # no inferSchema: every column is a string


def count_records_with_python(path):
    """Returns (number of data rows, header column names, number of rows whose field count differs from the header)."""
    csv.field_size_limit(min(sys.maxsize, 2**31 - 1))
    rows = bad = 0
    with open(path, encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f)
        header = next(reader, [])
        for row in reader:
            if not row:          # a completely empty line is not a record
                continue
            rows += 1
            if len(row) != len(header):
                bad += 1
    return rows, header, bad
