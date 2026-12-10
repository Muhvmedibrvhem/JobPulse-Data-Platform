-- STG dimensions: the DISTINCT cleaned values only. No surrogate keys and no Unknown rows here:
-- the keys are generated in the DWH (see dims.sql), when the DWH loads these tables.
-- UNIQUE ... NULLS NOT DISTINCT stops two rows with the same natural values (NULL counts as a value).
--
-- The two bridge dimensions (dim_skill, dim_role) are at the end. They keep their key columns and the Unknown
-- row for now, because their loaders (load_skill_to_stg, load_role_to_stg) still write them that way.

CREATE TABLE stg.dim_job (
  job_id           TEXT,                       -- Wuzzuf id taken from the link
  title            TEXT,
  link             TEXT,
  job_categories   TEXT,
  skills           TEXT,                       -- the skills Wuzzuf lists for the job, separated by " | "
  description      TEXT,
  responsibilities TEXT,
  requirements     TEXT,
  UNIQUE NULLS NOT DISTINCT (link)
);

CREATE TABLE stg.dim_company (
  company      TEXT,
  company_link TEXT,
  logo         TEXT,
  UNIQUE NULLS NOT DISTINCT (company, company_link, logo)
);

CREATE TABLE stg.dim_location (
  full_location TEXT,
  country       TEXT,
  city          TEXT,
  region        TEXT,
  UNIQUE NULLS NOT DISTINCT (full_location)
);

CREATE TABLE stg.dim_applicant_level (
  education_level TEXT,
  exp_level       TEXT,                        -- same values as career_level
  experience_band TEXT,                        -- derived from years of experience
  UNIQUE NULLS NOT DISTINCT (education_level, exp_level, experience_band)
);

CREATE TABLE stg.dim_salary_terms (
  salary_hidden   BOOLEAN,
  salary_currency TEXT,
  salary_period   TEXT,
  UNIQUE NULLS NOT DISTINCT (salary_hidden, salary_currency, salary_period)
);

CREATE TABLE stg.dim_work (
  work_types TEXT,
  workplace  TEXT,
  UNIQUE NULLS NOT DISTINCT (work_types, workplace)
);

CREATE TABLE stg.dim_date (
  full_date DATE PRIMARY KEY,                  -- the DWH computes date_key (YYYYMMDD) from it
  year      SMALLINT,
  month     SMALLINT,
  day       SMALLINT
);

CREATE TABLE stg.dim_university (
  university  TEXT,
  data_origin TEXT,                            -- real or synthetic
  UNIQUE NULLS NOT DISTINCT (university)
);

CREATE TABLE stg.dim_faculty (
  faculty        TEXT,
  degree_level   TEXT,
  duration_years SMALLINT,
  UNIQUE NULLS NOT DISTINCT (faculty, degree_level, duration_years)
);

CREATE TABLE stg.dim_program (
  program_id                          INT PRIMARY KEY,   -- the DWH uses it as program_key
  program_code                        TEXT,
  program_name                        TEXT,
  program_total_credit_hours          INT,
  program_total_credit_source         TEXT,
  program_compulsory_credits_computed INT
);

-- No unique constraint on the six natural columns: the descriptions are long and a
-- btree index entry has a size limit. The dbt tests check that combination instead.
CREATE TABLE stg.dim_course (
  course_code        TEXT,
  course_name        TEXT,
  course_description TEXT,
  description_source TEXT,
  prerequisite_code  TEXT,
  code_prefix        TEXT
);

CREATE TABLE stg.dim_term (
  year_level SMALLINT,
  semester   SMALLINT,
  UNIQUE NULLS NOT DISTINCT (year_level, semester)
);

-- Bridge dimensions: as they were (key = the id of the bridge file, plus the Unknown row).
CREATE TABLE stg.dim_skill (
  skill_key         INT PRIMARY KEY,                     -- = skill_id of the bridge, not generated
  skill_name        TEXT,
  skill_level       TEXT,                                -- concept or tool
  skill_type        TEXT,
  domain            TEXT,
  parent_skill_name TEXT,
  aliases           TEXT,                                -- strong aliases, separated by ;
  weak_aliases      TEXT,                                -- weak aliases, separated by ;
  external_id       TEXT
);

CREATE TABLE stg.dim_role (
  role_key       INT PRIMARY KEY,                        -- = role_id of the bridge, not generated
  role_name      TEXT,
  title_keywords TEXT,                                   -- words searched in the job title, separated by ;
  domain         TEXT
);

INSERT INTO stg.dim_skill (skill_key, skill_name, skill_level, skill_type, domain, parent_skill_name, aliases, weak_aliases, external_id)
  VALUES (-1, 'Unknown', 'Not stated', 'Not stated', 'Not stated', 'Not stated', 'Not stated', 'Not stated', 'Not stated') ON CONFLICT DO NOTHING;
INSERT INTO stg.dim_role (role_key, role_name, title_keywords, domain) VALUES (-1, 'Unknown', 'Not stated', 'Not stated') ON CONFLICT DO NOTHING;
