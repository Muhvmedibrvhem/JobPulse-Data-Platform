"""Cleaning rules for ODS -> STG, one function per table. Every function takes the raw ODS DataFrame (all text)
and returns a CleanResult with the cleaned DataFrame and the numbers that explain every row that was removed
or turned into NULL. Rules that can change by team decision live in config/settings.yaml (section "cleaning").

Rules that apply everywhere:
    * Text is trimmed. A blank value becomes NULL while the table is cleaned, and the NULL of a descriptive TEXT
      column becomes "Not stated" as the LAST step (fill_not_stated), so the DWH holds no NULL text.
      Numbers, dates and true/false stay NULL.
    * A number is the FIRST number found in the text ("3 hrs" -> 3, "2023-24" is handled by its own rule).
      Spark turns a failed cast into NULL without any error, so every NULL that was NOT blank in the file is counted
      in cast_failures. A non-zero count is printed by the load job.
    * Duplicates are removed, but the row that is kept is the most complete one, and duplicates that disagree
      with each other are counted (conflicting_duplicates) so that nothing is dropped silently.
"""
import re
from collections import namedtuple

from pyspark.sql import Window, functions as F, types as T

from common import config

# df: cleaned DataFrame | removed_null_key / removed_duplicates / conflicting_duplicates: row counts
# cast_failures: {column: rows whose text was not blank but could not be converted}
NOT_STATED = config.NOT_STATED
CleanResult = namedtuple("CleanResult", "df removed_null_key removed_duplicates conflicting_duplicates cast_failures")

PLACEHOLDERS = ("n/a", "na", "none", "null", "-", "?", "[null]", "not specified")
NUMBER_PATTERN = r"-?(?:\d+(?:\.\d*)?|\.\d+)"


# ----------------------------------------------------------------------------- small building blocks
def text(name, placeholders=()):
    """Trimmed text. Blank (and any listed placeholder) becomes NULL."""
    value = F.trim(F.col(name))
    bad = [""] + [p.lower() for p in placeholders]
    return F.when(F.lower(value).isin(*bad), F.lit(None)).otherwise(value)


def spaces_collapsed(name):
    value = F.trim(F.regexp_replace(F.col(name), r"\s+", " "))
    return F.when(value == "", F.lit(None)).otherwise(value)


def number(name):
    """First number in the text, as decimal. Thousands separators (1,200) are ignored. NULL if there is none."""
    value = F.regexp_extract(F.regexp_replace(F.trim(F.col(name)), ",", ""), NUMBER_PATTERN, 0)
    return F.when(value == "", F.lit(None)).otherwise(value.cast("decimal(20,6)"))


def whole_number(name, spark_type="int"):
    """A number that must be whole. 2.0 -> 2. 2.5 becomes NULL (and is counted as a cast failure)."""
    n = number(name)
    return F.when(n == F.floor(n), n.cast(spark_type)).otherwise(F.lit(None))


def one_decimal(name):
    """NUMERIC(3,1) in the STG tables. A value that does not fit becomes NULL (and is counted)."""
    return number(name).cast("decimal(3,1)")


def timestamp(name):
    return F.trim(F.col(name)).cast("timestamp")


def make_title_case(only_lower=False, keep_as_is=()):
    """UDF: ALL CAPS / all lower case text -> Title Case. Text with mixed case is already fine and is not touched.
    only_lower=True leaves ALL CAPS alone (skill names such as AWS, PHP, CI/CD are correct as they are)."""
    cfg = config.settings()["cleaning"]
    small = set(w.lower() for w in cfg["small_words"])
    acronyms = {k.lower(): v for k, v in cfg["acronyms"].items()}
    keep = set(keep_as_is)
    word = re.compile(r"[A-Za-z0-9]+(?:['’][A-Za-z]+)*")

    def title_case(value):
        if value is None or value in keep:
            return value
        is_lower = value == value.lower()
        is_upper = value == value.upper()
        if not (is_lower or (is_upper and not only_lower)):
            return value
        out, last, first = [], 0, True
        for m in word.finditer(value):
            out.append(value[last:m.start()])
            w = m.group().lower()
            if w in acronyms:
                out.append(acronyms[w])
            elif w in small and not first:
                out.append(w)
            else:
                out.append(w[0].upper() + w[1:])
            first, last = False, m.end()
        out.append(value[last:])
        return "".join(out)

    return F.udf(title_case, T.StringType())


def clean_list(name, drop_placeholders=True):
    """'b, A ;a' -> 'a;b'. Splits on , and ;, trims, lower-cases, removes blanks and duplicates, sorts."""
    parts = F.split(F.regexp_replace(F.coalesce(F.col(name), F.lit("")), ",", ";"), ";")
    items = F.transform(parts, lambda x: F.lower(F.trim(x)))
    if drop_placeholders:
        items = F.filter(items, lambda x: (x != "") & ~x.isin("n/a", "none", "null", "-"))
    else:
        items = F.filter(items, lambda x: x != "")
    return F.when(F.size(items) == 0, F.lit(None)).otherwise(F.array_join(F.array_sort(F.array_distinct(items)), ";"))


# ----------------------------------------------------------------------------- shared steps
def _apply(src, spec):
    """spec = [(output column name, Column expression, name of the raw column or None)].
    Returns the cleaned DataFrame and {column: cast failures} (non-blank raw text that ended as NULL)."""
    checks = []
    for name, expr, raw in spec:
        if raw is not None:
            raw_col = F.trim(F.col(raw))
            nonblank = (raw_col != "") & ~F.lower(raw_col).isin(*PLACEHOLDERS)
            checks.append(F.sum(F.when(nonblank & expr.isNull(), 1).otherwise(0)).alias(name))
    failures = src.agg(*checks).first().asDict() if checks else {}
    cleaned = src.select(*[expr.alias(name) for name, expr, _ in spec])
    return cleaned, {k: int(v or 0) for k, v in failures.items() if v}


def fill_not_stated(df, columns):
    """NULL -> 'Not stated' in these TEXT columns. It runs AFTER _keep_best_per_key: that step keeps the row with the
    most non-NULL columns, and a filled column would count as filled."""
    return df.fillna(NOT_STATED, subset=columns)


def _keep_best_per_key(df, keys):
    """One row per key. Rows with a NULL key are removed. Of several rows with the same key the most complete is kept.
    Returns (df, removed_null_key, removed_duplicates, conflicting_duplicates)."""
    columns = df.columns
    row_text = F.concat_ws("\u0001", *[F.coalesce(F.col(c).cast("string"), F.lit("\u0000")) for c in columns])
    scored = (df.withColumn("_row_hash", F.sha2(row_text, 256))
                .withColumn("_filled", sum(F.when(F.col(c).isNotNull(), 1).otherwise(0) for c in columns)))
    has_key = F.lit(True)
    for k in keys:
        has_key = has_key & F.col(k).isNotNull()
    with_key = scored.filter(has_key).cache()
    groups = with_key.groupBy(*keys).agg(F.countDistinct("_row_hash").alias("variants"), F.count("*").alias("n"))
    s = groups.agg(F.count("*").alias("keys"), F.sum("n").alias("rows"),
                   F.sum(F.when(F.col("variants") > 1, 1).otherwise(0)).alias("conflicts")).first()
    total = df.count()
    rows_with_key, distinct_keys, conflicts = int(s["rows"] or 0), int(s["keys"] or 0), int(s["conflicts"] or 0)
    order = Window.partitionBy(*keys).orderBy(F.desc("_filled"), F.col("_row_hash"))
    best = (with_key.withColumn("_rn", F.row_number().over(order)).filter(F.col("_rn") == 1)
                    .select(*columns))
    return best, total - rows_with_key, rows_with_key - distinct_keys, conflicts


# ----------------------------------------------------------------------------- the five tables
def clean_skill(raw):
    cfg = config.settings()["cleaning"]
    title = make_title_case(only_lower=True, keep_as_is=cfg["keep_lower_case"])
    spec = [
        ("skill_key", whole_number("skill_id"), "skill_id"),
        ("skill_name", title(F.trim(F.col("skill_name"))), "skill_name"),
        ("skill_level", F.lower(text("skill_level")), "skill_level"),
        ("skill_type", text("skill_type"), "skill_type"),
        ("domain", F.lower(text("domain")), "domain"),
        ("parent_skill_name", spaces_collapsed("parent_skill_name"), "parent_skill_name"),
        ("aliases", clean_list("aliases"), None),
        ("weak_aliases", clean_list("weak_aliases"), None),
        ("external_id", text("external_id", PLACEHOLDERS), None),
    ]
    cleaned, failures = _apply(raw, spec)
    df, null_key, dups, conflicts = _keep_best_per_key(cleaned, ["skill_key"])
    df = fill_not_stated(df, ["skill_level", "skill_type", "domain", "parent_skill_name", "aliases", "weak_aliases",
                              "external_id"])
    return CleanResult(df, null_key, dups, conflicts, failures)


def clean_role(raw):
    title = make_title_case()
    spec = [
        ("role_key", whole_number("role_id"), "role_id"),
        ("role_name", title(F.trim(F.col("role_name"))), "role_name"),
        ("title_keywords", clean_list("title_keywords", drop_placeholders=False), None),
        ("domain", F.lower(text("domain")), "domain"),
    ]
    cleaned, failures = _apply(raw, spec)
    df, null_key, dups, conflicts = _keep_best_per_key(cleaned, ["role_key"])
    df = fill_not_stated(df, ["title_keywords", "domain"])
    return CleanResult(df, null_key, dups, conflicts, failures)


def clean_bridge_rules(raw):
    spec = [
        ("rule_type", F.lower(text("rule_type")), "rule_type"),
        ("rule_key", text("rule_key"), "rule_key"),
        ("rule_value", text("rule_value"), "rule_value"),
        ("notes", text("notes", PLACEHOLDERS), None),
    ]
    cleaned, failures = _apply(raw, spec)
    df, null_key, dups, conflicts = _keep_best_per_key(cleaned, ["rule_type", "rule_key"])
    df = fill_not_stated(df, ["rule_value", "notes"])
    return CleanResult(df, null_key, dups, conflicts, failures)


def clean_university(raw):
    title = make_title_case()
    group_map = config.settings()["cleaning"].get("requirement_group_map") or {}
    group = F.regexp_replace(F.lower(F.trim(F.col("requirement_group"))), r"\s+", "_")
    group = F.when(group == "", F.lit(None)).otherwise(group)

    course_type = F.lower(F.trim(F.col("course_type")))
    for old_group, by_type in group_map.items():          # {old group: {course_type: standard group}}
        for kind, new_group in by_type.items():
            group = F.when((group == old_group) & (course_type == kind), F.lit(new_group)).otherwise(group)

    level = F.lower(F.trim(F.col("degree_level")))
    degree = (F.when(level.isin("bachelor", "bachelor's"), F.lit("Bachelor"))
               .when(level == "", F.lit(None)).otherwise(title(F.trim(F.col("degree_level")))))
    word = F.lower(F.trim(F.col("semester")))
    semester = (F.when(word == "first", 1).when(word == "second", 2).when(word == "third", 3)
                 .when(word == "fourth", 4).when(word == "fifth", 5).when(word == "sixth", 6)
                 .when(word == "seventh", 7).when(word == "eighth", 8)
                 .otherwise(whole_number("semester", "smallint")).cast("smallint"))
    year_text = F.regexp_extract(F.trim(F.col("curriculum_year")), r"^(\d{4})", 1)
    spec = [
        ("university", title(F.trim(F.col("university"))), "university"),
        ("faculty", spaces_collapsed("faculty"), "faculty"),
        ("program_id", whole_number("program_id"), "program_id"),
        ("program_code", F.upper(text("program_code")), "program_code"),
        ("program_name", spaces_collapsed("program_name"), "program_name"),
        ("curriculum_year", F.when(year_text == "", F.lit(None)).otherwise(year_text.cast("int")), "curriculum_year"),
        ("degree_level", degree, "degree_level"),
        ("duration_years", whole_number("duration_years", "smallint"), "duration_years"),
        ("program_total_credit_hours", whole_number("program_total_credit_hours"), "program_total_credit_hours"),
        ("program_total_credit_source", text("program_total_credit_source"), None),
        ("program_compulsory_credits_computed", whole_number("program_compulsory_credits_computed"),
         "program_compulsory_credits_computed"),
        ("course_code", F.upper(text_without_spaces("course_code")), "course_code"),
        ("course_name", title(F.trim(F.col("course_name"))), "course_name"),
        ("course_description", text("course_description", PLACEHOLDERS + ("tbd",)), None),
        ("description_source", text("description_source"), None),
        ("course_type", F.lower(text("course_type")), "course_type"),
        ("requirement_group", group, "requirement_group"),
        ("semester", semester, "semester"),
        ("year_level", whole_number("year_level", "smallint"), "year_level"),
        ("credit_hours", one_decimal("credit_hours"), "credit_hours"),
        ("credit_source", text("credit_source"), None),
        ("lecture_hours", one_decimal("lecture_hours"), "lecture_hours"),
        ("lab_hours", one_decimal("lab_hours"), "lab_hours"),
        ("prerequisite_text", text("prerequisite_text"), None),
        ("prerequisite_code", F.upper(text_without_spaces("prerequisite_code")), None),
        ("prerequisite_source", text("prerequisite_source"), None),
        ("code_prefix", F.upper(text("code_prefix")), None),
        ("source_file", text("source_file"), None),
        ("source_page", whole_number("source_page"), "source_page"),
        ("notes", text("notes"), None),
        ("data_origin", F.lower(text("data_origin")), None),
    ]
    cleaned, failures = _apply(raw, spec)
    cleaned = cleaned.cache()
    rows = cleaned.count()
    unique = cleaned.dropDuplicates()
    # not filled: university, program_id, course_code, course_name (they identify the row) and course_type (tested)
    unique = fill_not_stated(unique, [
        "faculty", "program_code", "program_name", "degree_level", "program_total_credit_source", "course_description",
        "description_source", "requirement_group", "credit_source", "prerequisite_text", "prerequisite_code",
        "prerequisite_source", "code_prefix", "source_file", "notes", "data_origin"])
    return CleanResult(unique, 0, rows - unique.count(), 0, failures)


def clean_jobs(raw):
    min_exp, max_exp = whole_number("min_exp"), whole_number("max_exp")
    flag = F.lower(F.trim(F.col("salary_hidden")))
    salary_hidden = (F.when(flag.isin("true", "t", "1", "yes"), F.lit(True))
                      .when(flag.isin("false", "f", "0", "no"), F.lit(False)).otherwise(F.lit(None)))
    spec = [
        ("title", text("title"), None),
        ("link", text("link"), None),
        ("company", text("company"), None),
        ("company_link", text("company_link"), None),
        ("location", F.when(F.trim(F.col("location")) == "", F.lit(None))
                      .otherwise(F.regexp_replace(F.trim(F.col("location")), r"\s*\|\s*", " | ")), None),
        ("posted", text("posted"), None),
        ("logo", text("logo"), None),
        ("badges", text("badges"), None),
        ("exp_level", text("exp_level"), None),
        ("years_exp", text("years_exp"), None),
        ("tags", text("tags"), None),
        ("search_query", text("search_query"), None),
        ("scraped_at", timestamp("scraped_at"), "scraped_at"),
        ("run_id", text("run_id"), None),
        ("posted_at", timestamp("posted_at"), "posted_at"),
        ("expires_at", timestamp("expires_at"), "expires_at"),
        ("vacancies", whole_number("vacancies"), "vacancies"),
        ("applicants", whole_number("applicants"), "applicants"),
        ("min_exp", min_exp, "min_exp"),
        ("max_exp", max_exp, "max_exp"),
        ("career_level", text("career_level"), None),
        ("education_level", text("education_level", PLACEHOLDERS), None),
        ("salary_hidden", salary_hidden, "salary_hidden"),
        ("salary_min", whole_number("salary_min"), "salary_min"),
        ("salary_max", whole_number("salary_max"), "salary_max"),
        ("salary_currency", F.upper(text("salary_currency")), None),
        ("salary_period", F.lower(text("salary_period")), None),
        ("job_categories", text("job_categories"), None),
        ("skills", text("skills"), None),
        ("work_types", text("work_types"), None),
        ("workplace", text("workplace"), None),
        ("description", text("description"), None),
        ("responsibilities", text("responsibilities"), None),
        ("requirements", text("requirements"), None),
        ("requirements_list", text("requirements_list"), None),
        ("experience_band",
         F.when(min_exp.isNotNull() & max_exp.isNotNull(), F.concat(min_exp.cast("string"), F.lit(" - "), max_exp.cast("string")))
          .when(min_exp.isNotNull(), F.concat(min_exp.cast("string"), F.lit("+")))
          .when(max_exp.isNotNull(), F.concat(F.lit("Up to "), max_exp.cast("string"))), None),
    ]
    cleaned, failures = _apply(raw, spec)
    # link is unique in ODS already. A repeated or empty link here would mean something went wrong earlier.
    df, null_key, dups, conflicts = _keep_best_per_key(cleaned, ["link"])
    # career_level and exp_level both hold the one level the DWH uses (career_level first), so that
    # coalesce(career_level, exp_level) in the DWH join is never NULL and never hides a real exp_level.
    level = F.coalesce(F.col("career_level"), F.col("exp_level"), F.lit(NOT_STATED))
    df = df.withColumn("career_level", level).withColumn("exp_level", level)
    # not filled: link (the key), run_id (the watermark) and the numbers, dates and salary_hidden
    df = fill_not_stated(df, [
        "title", "company", "company_link", "location", "posted", "logo", "badges", "years_exp", "tags", "search_query",
        "education_level", "salary_currency", "salary_period", "job_categories", "skills", "work_types", "workplace",
        "description", "responsibilities", "requirements", "requirements_list", "experience_band"])
    return CleanResult(df, null_key, dups, conflicts, failures)


def text_without_spaces(name):
    """Trimmed text with every space/tab removed ('CS 101' -> 'CS101'). Blank becomes NULL."""
    value = F.regexp_replace(F.col(name), r"\s+", "")
    return F.when(value == "", F.lit(None)).otherwise(value)


    