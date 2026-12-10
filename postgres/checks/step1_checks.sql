-- Run after "docker compose up" to check step 1. Expected results are in the comments.
-- Connect to each database in turn (DBeaver, or:  psql -h localhost -p <PG_PORT> -U <PG_USER> -d <db> -f this_file).

-- In jobpulse_ods:  ods = 5 tables, ops = 2 tables.
-- In jobpulse_stg:  stg = 21 tables (2 OBTs + bridge_rules + load_audit + 14 dims + 3 helpers).
-- In jobpulse_dwh:  dwh = 20 tables (14 dims + 6 facts), mart = 0 tables.
SELECT table_schema, count(*) AS tables
FROM information_schema.tables
WHERE table_schema IN ('ods','ops','stg','dwh','mart') AND table_type = 'BASE TABLE'
GROUP BY table_schema ORDER BY table_schema;

-- In jobpulse_dwh: every dimension has its Unknown row (14 rows, each with count 1, key -1).
SELECT 'dim_job' AS dim, count(*) FROM dwh.dim_job WHERE job_key = -1
UNION ALL SELECT 'dim_company', count(*) FROM dwh.dim_company WHERE company_key = -1
UNION ALL SELECT 'dim_location', count(*) FROM dwh.dim_location WHERE location_key = -1
UNION ALL SELECT 'dim_applicant_level', count(*) FROM dwh.dim_applicant_level WHERE applicant_key = -1
UNION ALL SELECT 'dim_salary_terms', count(*) FROM dwh.dim_salary_terms WHERE salary_key = -1
UNION ALL SELECT 'dim_work', count(*) FROM dwh.dim_work WHERE work_key = -1
UNION ALL SELECT 'dim_university', count(*) FROM dwh.dim_university WHERE university_key = -1
UNION ALL SELECT 'dim_faculty', count(*) FROM dwh.dim_faculty WHERE faculty_key = -1
UNION ALL SELECT 'dim_program', count(*) FROM dwh.dim_program WHERE program_key = -1
UNION ALL SELECT 'dim_course', count(*) FROM dwh.dim_course WHERE course_key = -1
UNION ALL SELECT 'dim_term', count(*) FROM dwh.dim_term WHERE term_key = -1
UNION ALL SELECT 'dim_skill', count(*) FROM dwh.dim_skill WHERE skill_key = -1
UNION ALL SELECT 'dim_role', count(*) FROM dwh.dim_role WHERE role_key = -1
UNION ALL SELECT 'dim_date', count(*) FROM dwh.dim_date WHERE date_key = -1;

-- In jobpulse_stg: only the two bridge dimensions have an Unknown row (2 rows, each with count 1). The other STG
-- dimensions have no keys and no Unknown row (the DWH makes them).
SELECT 'dim_skill' AS dim, count(*) FROM stg.dim_skill WHERE skill_key = -1
UNION ALL SELECT 'dim_role', count(*) FROM stg.dim_role WHERE role_key = -1;

-- In jobpulse_ods: the two watermark rows exist (2 rows, last_run_id empty).
SELECT * FROM ops.watermark;
