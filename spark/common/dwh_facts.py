"""The SQL of the 6 facts (the guide's T-SQL written for Spark SQL).

Spark cannot JOIN two databases, so the sources are registered as temp views first:
    stg_<table>  = a table of jobpulse_stg          dwh_<table> = a table of jobpulse_dwh
NULL-safe equality (<=>) replaces ISNULL(a,'') = ISNULL(b,''). A key that is not found becomes -1 (the Unknown row).
"""
from common.dwh_loading import DIM_KEYS, read_table

STG_SOURCES = ["obt_job", "obt_university", "job_role", "job_skills", "course_skills", "bridge_rules"]
TYPE_FACTOR = "CASE pc.course_type WHEN 'compulsory' THEN 1.0 WHEN 'elective' THEN 0.6 WHEN 'project' THEN 0.3 ELSE 0.6 END"


def register(spark, layer, tables):
    for table in tables:
        read_table(spark, layer, table).createOrReplaceTempView(f"{layer}_{table}")


def register_sources(spark):
    register(spark, "stg", STG_SOURCES)
    register(spark, "dwh", list(DIM_KEYS))


JOB_POST = """
SELECT coalesce(j.job_key, -1) AS job_key, coalesce(r.role_id, -1) AS role_key,
       coalesce(c.company_key, -1) AS company_key, coalesce(l.location_key, -1) AS location_key,
       coalesce(s.salary_key, -1) AS salary_key, coalesce(w.work_key, -1) AS work_key,
       coalesce(a.applicant_key, -1) AS applicant_key,
       coalesce(CAST(date_format(o.posted_at, 'yyyyMMdd') AS INT), -1) AS posted_date_key,
       coalesce(CAST(date_format(o.expires_at, 'yyyyMMdd') AS INT), -1) AS expired_date_key,
       coalesce(CAST(date_format(o.scraped_at, 'yyyyMMdd') AS INT), -1) AS scraped_date_key,
       o.vacancies, o.applicants, o.min_exp, o.max_exp, o.salary_min, o.salary_max
FROM stg_obt_job o
LEFT JOIN dwh_dim_job j ON j.link = o.link AND j.job_key <> -1
LEFT JOIN stg_job_role r ON r.job_link = o.link
LEFT JOIN dwh_dim_company c ON c.company <=> o.company AND c.company_link <=> o.company_link
      AND c.logo <=> o.logo AND c.company_key <> -1
LEFT JOIN dwh_dim_location l ON l.full_location = o.location AND l.location_key <> -1
LEFT JOIN dwh_dim_salary_terms s ON s.salary_hidden <=> o.salary_hidden AND s.salary_currency <=> o.salary_currency
      AND s.salary_period <=> o.salary_period AND s.salary_key <> -1
LEFT JOIN dwh_dim_work w ON w.work_types <=> o.work_types AND w.workplace <=> o.workplace AND w.work_key <> -1
LEFT JOIN dwh_dim_applicant_level a ON a.education_level <=> o.education_level
      AND a.exp_level <=> coalesce(o.career_level, o.exp_level)
      AND a.experience_band <=> o.experience_band AND a.applicant_key <> -1
"""

JOB_SKILL = """
SELECT j.job_key, s.skill_key, js.match_strength
FROM stg_job_skills js
JOIN dwh_dim_job j ON j.link = js.job_link AND j.job_key <> -1
JOIN dwh_dim_skill s ON s.skill_key = js.skill_id AND s.skill_key <> -1
"""

PROGRAM_COURSE = """
SELECT coalesce(u.university_key, -1) AS university_key, coalesce(f.faculty_key, -1) AS faculty_key,
       coalesce(t.term_key, -1) AS term_key, coalesce(o.program_id, -1) AS program_key,
       coalesce(c.course_key, -1) AS course_key,
       o.curriculum_year, o.course_type, o.requirement_group, o.credit_hours, o.lecture_hours, o.lab_hours
FROM stg_obt_university o
LEFT JOIN dwh_dim_university u ON u.university = o.university AND u.university_key <> -1
LEFT JOIN dwh_dim_faculty f ON f.faculty <=> o.faculty AND f.degree_level <=> o.degree_level
      AND f.duration_years <=> o.duration_years AND f.faculty_key <> -1
LEFT JOIN dwh_dim_term t ON t.year_level <=> o.year_level AND t.semester <=> o.semester
LEFT JOIN dwh_dim_course c ON c.course_code <=> o.course_code AND c.course_name <=> o.course_name
      AND c.course_description <=> o.course_description AND c.description_source <=> o.description_source
      AND c.prerequisite_code <=> o.prerequisite_code AND c.code_prefix <=> o.code_prefix AND c.course_key <> -1
"""

COURSE_SKILL = """
WITH oc AS (
  SELECT DISTINCT university, course_code, course_name, course_description, description_source,
         prerequisite_code, code_prefix FROM stg_obt_university)
SELECT c.course_key, s.skill_key, max(cs.match_strength) AS match_strength
FROM stg_course_skills cs
JOIN dwh_dim_skill s ON s.skill_key = cs.skill_id AND s.skill_key <> -1
JOIN oc ON oc.university = cs.university AND oc.course_code = cs.course_code
JOIN dwh_dim_course c ON c.course_code <=> oc.course_code AND c.course_name <=> oc.course_name
     AND c.course_description <=> oc.course_description AND c.description_source <=> oc.description_source
     AND c.prerequisite_code <=> oc.prerequisite_code AND c.code_prefix <=> oc.code_prefix AND c.course_key <> -1
GROUP BY c.course_key, s.skill_key
"""


def program_role(spark, min_jobs_per_role):
    """Part 1-3 of the guide (5.5). Needs the views dwh_fact_job_post, dwh_fact_job_skill, dwh_fact_program_course,
    dwh_fact_course_skill, dwh_dim_skill, dwh_dim_program, dwh_dim_role and stg_bridge_rules."""
    n_all = spark.sql("SELECT count(*) FROM dwh_fact_job_post").first()[0]
    spark.sql("SELECT role_key, count(*) AS n FROM dwh_fact_job_post WHERE role_key <> -1 GROUP BY role_key"
              ).createOrReplaceTempView("role_n")
    spark.sql("""
        SELECT DISTINCT js.job_key, 'concept' AS lvl,
               CASE WHEN s.skill_level = 'tool' THEN s.parent_skill_name ELSE s.skill_name END AS item
        FROM dwh_fact_job_skill js JOIN dwh_dim_skill s ON s.skill_key = js.skill_key WHERE s.domain <> 'soft'
        UNION ALL
        SELECT DISTINCT js.job_key, 'tool' AS lvl, CAST(js.skill_key AS STRING) AS item
        FROM dwh_fact_job_skill js JOIN dwh_dim_skill s ON s.skill_key = js.skill_key
        WHERE s.domain <> 'soft' AND s.skill_level = 'tool'""").createOrReplaceTempView("job_item")
    spark.sql(f"""
        SELECT x.program_key, x.lvl, x.item, max(x.score) AS cov FROM (
          SELECT pc.program_key, 'concept' AS lvl,
                 CASE WHEN s.skill_level = 'tool' THEN s.parent_skill_name ELSE s.skill_name END AS item,
                 CAST(cs.match_strength AS DOUBLE) * {TYPE_FACTOR} AS score
          FROM dwh_fact_program_course pc JOIN dwh_fact_course_skill cs ON cs.course_key = pc.course_key
          JOIN dwh_dim_skill s ON s.skill_key = cs.skill_key WHERE s.domain <> 'soft'
          UNION ALL
          SELECT pc.program_key, 'tool' AS lvl, CAST(cs.skill_key AS STRING) AS item,
                 CAST(cs.match_strength AS DOUBLE) * {TYPE_FACTOR} AS score
          FROM dwh_fact_program_course pc JOIN dwh_fact_course_skill cs ON cs.course_key = pc.course_key
          JOIN dwh_dim_skill s ON s.skill_key = cs.skill_key
          WHERE s.domain <> 'soft' AND s.skill_level = 'tool') x
        GROUP BY x.program_key, x.lvl, x.item""").createOrReplaceTempView("prog_item")
    spark.sql(f"SELECT lvl, item, count(*) * 1.0 / {n_all} AS d_all FROM job_item GROUP BY lvl, item"
              ).createOrReplaceTempView("item_all")
    spark.sql(f"""
        SELECT x.role_key, x.lvl, x.item, x.d_role - coalesce(a.d_all, 0) AS lift
        FROM (SELECT jp.role_key, ji.lvl, ji.item, count(*) * 1.0 / rn.n AS d_role
              FROM dwh_fact_job_post jp JOIN job_item ji ON ji.job_key = jp.job_key
              JOIN role_n rn ON rn.role_key = jp.role_key
              WHERE rn.n >= {min_jobs_per_role} GROUP BY jp.role_key, ji.lvl, ji.item, rn.n) x
        LEFT JOIN item_all a ON a.lvl = x.lvl AND a.item = x.item
        WHERE x.d_role >= 0.15 AND x.d_role - coalesce(a.d_all, 0) >= 0.05""").createOrReplaceTempView("role_item")
    spark.sql("""
        SELECT p.program_key, ri.role_key, ri.lvl, sum(ri.lift * coalesce(pit.cov, 0)) / sum(ri.lift) AS fit
        FROM dwh_dim_program p CROSS JOIN role_item ri
        LEFT JOIN prog_item pit ON pit.program_key = p.program_key AND pit.lvl = ri.lvl AND pit.item = ri.item
        WHERE p.program_key > 0 GROUP BY p.program_key, ri.role_key, ri.lvl""").createOrReplaceTempView("fit")
    return spark.sql("""
        SELECT x.program_key, x.role_key,
               CAST(x.data_fit AS DECIMAL(4,3)) AS data_fit, CAST(x.concept_fit AS DECIMAL(4,3)) AS concept_fit,
               CAST(x.tool_fit AS DECIMAL(4,3)) AS tool_fit, CAST(x.jobs_in_role AS INT) AS jobs_in_role,
               CASE WHEN x.data_fit IS NOT NULL THEN
                      CASE WHEN x.data_fit >= 0.50 THEN 'primary' WHEN x.data_fit >= 0.40 THEN 'secondary' ELSE 'weak' END
                    ELSE coalesce(pr.rule_value, 'unknown') END AS relevance,
               CASE WHEN x.data_fit IS NOT NULL THEN 'data' ELSE 'manual_prior' END AS fit_source
        FROM (SELECT p.program_key, p.program_code, r.role_key, r.role_name, coalesce(rn.n, 0) AS jobs_in_role,
                     round(cf.fit, 3) AS concept_fit, round(tf.fit, 3) AS tool_fit,
                     CASE WHEN cf.fit IS NULL THEN NULL WHEN tf.fit IS NULL THEN round(cf.fit, 3)
                          ELSE round(0.7 * cf.fit + 0.3 * tf.fit, 3) END AS data_fit
              FROM dwh_dim_program p CROSS JOIN dwh_dim_role r
              LEFT JOIN role_n rn ON rn.role_key = r.role_key
              LEFT JOIN fit cf ON cf.program_key = p.program_key AND cf.role_key = r.role_key AND cf.lvl = 'concept'
              LEFT JOIN fit tf ON tf.program_key = p.program_key AND tf.role_key = r.role_key AND tf.lvl = 'tool'
              WHERE p.program_key > 0 AND r.role_key > 0) x
        LEFT JOIN stg_bridge_rules pr ON pr.rule_type = 'program_role_prior'
              AND pr.rule_key = concat(x.program_code, '|', x.role_name)""")


def skill_gap(spark, snapshot_date_key, min_jobs_per_role=8):
    """Guide 5.6. Needs dwh_fact_job_post, dwh_fact_job_skill, dwh_fact_program_course, dwh_fact_course_skill,
    dwh_fact_program_role."""
    return spark.sql(f"""
        WITH role_jobs AS (
          SELECT role_key, count(*) AS jobs_in_role FROM dwh_fact_job_post WHERE role_key <> -1 GROUP BY role_key),
        demand AS (
          SELECT jp.role_key, js.skill_key, count(DISTINCT jp.job_key) AS jobs_requesting
          FROM dwh_fact_job_post jp JOIN dwh_fact_job_skill js ON js.job_key = jp.job_key
          WHERE jp.role_key <> -1 GROUP BY jp.role_key, js.skill_key),
        cov AS (
          SELECT pc.program_key, cs.skill_key,
                 max(CAST(cs.match_strength AS DOUBLE) * {TYPE_FACTOR}) AS coverage_weight,
                 count(DISTINCT pc.course_key) AS course_count,
                 max(CASE WHEN cs.match_strength >= 0.5 THEN 1 ELSE 0 END) AS has_primary_evidence
          FROM dwh_fact_program_course pc JOIN dwh_fact_course_skill cs ON cs.course_key = pc.course_key
          GROUP BY pc.program_key, cs.skill_key)
        SELECT pr.program_key, pr.role_key, d.skill_key, {int(snapshot_date_key)} AS snapshot_date_key,
               CAST(d.jobs_requesting AS INT) AS jobs_requesting,
               CAST(round(100.0 * d.jobs_requesting / rj.jobs_in_role, 2) AS DECIMAL(5,2)) AS demand_pct,
               CAST(round(coalesce(c.coverage_weight, 0), 2) AS DECIMAL(5,2)) AS coverage_weight,
               CAST(coalesce(c.course_count, 0) AS INT) AS course_count,
               CAST(round((100.0 * d.jobs_requesting / rj.jobs_in_role) * (1 - coalesce(c.coverage_weight, 0)), 2)
                    AS DECIMAL(5,2)) AS gap_score,
               CASE WHEN c.coverage_weight IS NULL THEN 'gap' WHEN c.coverage_weight < 0.6 THEN 'partial'
                    ELSE 'covered' END AS gap_status,
               rj.jobs_in_role < {int(min_jobs_per_role)} AS low_sample,
               coalesce(c.has_primary_evidence, 0) = 1 AS has_primary_evidence
        FROM dwh_fact_program_role pr
        JOIN role_jobs rj ON rj.role_key = pr.role_key
        JOIN demand d ON d.role_key = pr.role_key
        LEFT JOIN cov c ON c.program_key = pr.program_key AND c.skill_key = d.skill_key
        WHERE pr.relevance IN ('primary', 'secondary')""")