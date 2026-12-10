-- ONE-TIME: gives the existing Unknown rows (key -1) the same text values as a new database gets from
-- lib/seed_unknown.sql ('Not stated' instead of NULL). A NEW database does not need this file.
-- Run it once in jobpulse_stg (Part 1) and once in jobpulse_dwh (Part 2). Safe to run again.

-- ===== Part 1: connect to jobpulse_stg =====
-- \connect jobpulse_stg
UPDATE stg.dim_skill SET skill_level = 'Not stated', skill_type = 'Not stated', domain = 'Not stated',
       parent_skill_name = 'Not stated', aliases = 'Not stated', weak_aliases = 'Not stated', external_id = 'Not stated'
 WHERE skill_key = -1;
UPDATE stg.dim_role SET title_keywords = 'Not stated', domain = 'Not stated' WHERE role_key = -1;

-- ===== Part 2: connect to jobpulse_dwh =====
-- \connect jobpulse_dwh
UPDATE dwh.dim_job SET job_categories = 'Not stated', skills = 'Not stated', description = 'Not stated',
       responsibilities = 'Not stated', requirements = 'Not stated' WHERE job_key = -1;
UPDATE dwh.dim_company SET company_link = 'Not stated', logo = 'Not stated' WHERE company_key = -1;
UPDATE dwh.dim_program SET program_total_credit_source = 'Not stated' WHERE program_key = -1;
UPDATE dwh.dim_course SET course_description = 'Not stated', description_source = 'Not stated',
       prerequisite_code = 'Not stated', code_prefix = 'Not stated' WHERE course_key = -1;
UPDATE dwh.dim_skill SET skill_level = 'Not stated', skill_type = 'Not stated', domain = 'Not stated',
       parent_skill_name = 'Not stated', aliases = 'Not stated', weak_aliases = 'Not stated', external_id = 'Not stated'
 WHERE skill_key = -1;
UPDATE dwh.dim_role SET title_keywords = 'Not stated', domain = 'Not stated' WHERE role_key = -1;
