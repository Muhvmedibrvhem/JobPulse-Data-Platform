"""STG helper tables: job_role, job_skills, course_skills (free text -> links). Rules come from stg.bridge_rules."""
from common.load_ods_table_into_stg_table import parse_initial_mode
from common.session import get_spark
from common.stg_io import replace_table, rows_of
from common.stg_matching import clean_text, course_skills, job_role, job_skills


if __name__ == "__main__":
    parse_initial_mode()
    spark = get_spark("load_helper_tables_to_stg")
    rules = rows_of(spark, "bridge_rules")
    skills, roles = rows_of(spark, "dim_skill"), rows_of(spark, "dim_role")
    jobs = rows_of(spark, "dim_job")

    roles_found, without_role, multi = job_role(jobs, roles)
    print(f"STG HELPERS job_role: {without_role} job(s) without a role, {multi} job(s) matched more than one role")
    replace_table(spark, "job_role", roles_found, "job_link string, role_id int")
    replace_table(spark, "job_skills", job_skills(jobs, skills, rules),
                  "job_link string, skill_id int, match_strength double", "match_strength")

    # one row per (university, course_code): the row with the longest description
    best = {}
    for r in rows_of(spark, "obt_university", "course_code IS NOT NULL AND university IS NOT NULL"):
        key = (r["university"], r["course_code"])
        if key not in best or len(clean_text(r["course_description"])) > len(clean_text(best[key]["course_description"])):
            best[key] = r
    found, assumed = course_skills(list(best.values()), skills, rules)
    print(f"STG HELPERS course_skills: {len(best)} courses, {len(found)} rows ({assumed} from assumed tools)")
    replace_table(spark, "course_skills", found,
                  "university string, course_code string, skill_id int, match_strength double", "match_strength")
    spark.stop()