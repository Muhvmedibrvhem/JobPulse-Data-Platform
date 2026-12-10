-- Step 3 checks: run after initial_load has finished the STG tasks.
-- psql:  docker compose exec postgres psql -U $PG_USER -d jobpulse_stg -f /checks/step3_stg_checks.sql   (or paste into pgAdmin, database jobpulse_stg)

-- 1) Row counts. Expected with the bridge/university test files: skill 286, role 41, rules 100, university 3041.
--    (dim_skill and dim_role have one extra row each: the Unknown row, key -1, which is kept on purpose.)
SELECT 'dim_skill' AS table_name, count(*) FILTER (WHERE skill_key <> -1) AS rows, count(DISTINCT skill_key) FILTER (WHERE skill_key <> -1) AS distinct_keys FROM stg.dim_skill
UNION ALL SELECT 'dim_role',  count(*) FILTER (WHERE role_key <> -1),  count(DISTINCT role_key) FILTER (WHERE role_key <> -1) FROM stg.dim_role
UNION ALL SELECT 'bridge_rules', count(*), count(DISTINCT (rule_type, rule_key)) FROM stg.bridge_rules
UNION ALL SELECT 'obt_university', count(*), count(DISTINCT course_code) FROM stg.obt_university
UNION ALL SELECT 'obt_job', count(*), count(DISTINCT link) FROM stg.obt_job;

-- 2) The Unknown rows are still there (must return 2 rows).
SELECT 'dim_skill' AS dim, skill_key AS key FROM stg.dim_skill WHERE skill_key = -1
UNION ALL SELECT 'dim_role', role_key FROM stg.dim_role WHERE role_key = -1;

-- 3) Every parent_skill_name is the name of a skill (must be 0).
SELECT count(*) AS parents_without_a_skill
FROM stg.dim_skill c
WHERE c.parent_skill_name <> 'Not stated'
  AND NOT EXISTS (SELECT 1 FROM stg.dim_skill p WHERE p.skill_name = c.parent_skill_name);

-- 4) Values that were spelled in several ways are one spelling now.
SELECT skill_level, count(*) FROM stg.dim_skill WHERE skill_key <> -1 GROUP BY 1 ORDER BY 1;         -- concept, soft, tool
SELECT degree_level, count(*) FROM stg.obt_university GROUP BY 1 ORDER BY 1;                           -- Bachelor
SELECT course_type, count(*) FROM stg.obt_university GROUP BY 1 ORDER BY 1;                           -- lower case
SELECT requirement_group, count(*) FROM stg.obt_university GROUP BY 1 ORDER BY 2 DESC;                 -- 14 values until config/settings.yaml (cleaning.requirement_group_map) is filled
SELECT curriculum_year, count(*) FROM stg.obt_university GROUP BY 1 ORDER BY 1;                        -- 4-digit years only

-- 5) Placeholders became 'Not stated' (all must be 0).
SELECT count(*) FILTER (WHERE lower(course_description) IN ('tbd','n/a','na','none','null','-')) AS description_placeholders,
       count(*) FILTER (WHERE semester IS NOT NULL AND semester NOT BETWEEN 1 AND 8)             AS semester_out_of_range
FROM stg.obt_university;

-- 6) Jobs: types and the derived column.
SELECT count(*) FILTER (WHERE min_exp IS NULL) AS no_min_exp,
       count(*) FILTER (WHERE salary_min IS NULL AND salary_max IS NULL) AS no_salary,
       count(*) FILTER (WHERE experience_band = 'Not stated') AS no_experience_band,
       min(posted_at) AS first_posted, max(posted_at) AS last_posted
FROM stg.obt_job;

-- 7) No descriptive TEXT column holds a NULL: missing text is 'Not stated' (all must be 0).
--    Not filled on purpose: link, run_id, university, course_code, course_name, course_type.
SELECT count(*) FILTER (WHERE company IS NULL OR company_link IS NULL OR logo IS NULL OR location IS NULL) AS company_or_location_nulls,
       count(*) FILTER (WHERE education_level IS NULL OR experience_band IS NULL OR exp_level IS NULL OR career_level IS NULL) AS level_nulls,
       count(*) FILTER (WHERE description IS NULL OR responsibilities IS NULL OR requirements IS NULL) AS text_nulls
FROM stg.obt_job;
SELECT count(*) FILTER (WHERE course_description IS NULL OR prerequisite_code IS NULL OR description_source IS NULL OR code_prefix IS NULL) AS course_nulls
FROM stg.obt_university;
