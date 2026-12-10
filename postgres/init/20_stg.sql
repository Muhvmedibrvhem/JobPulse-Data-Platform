-- STG: cleaned layer. Same names as ODS, but real data types. Blank values are NULL.
-- The dimensions here hold the cleaned distinct values only (lib/stg_dims.sql). The keys are made in the DWH.
\connect jobpulse_stg

CREATE SCHEMA IF NOT EXISTS stg;

-- Cleaned copy of ods.obt_job. No key columns. experience_band is derived in STG.
CREATE TABLE stg.obt_job (
  title             TEXT,
  link              TEXT,
  company           TEXT,
  company_link      TEXT,
  location          TEXT,
  posted            TEXT,
  logo              TEXT,
  badges            TEXT,
  exp_level         TEXT,
  years_exp         TEXT,
  tags              TEXT,
  search_query      TEXT,
  scraped_at        TIMESTAMP,
  run_id            TEXT,
  posted_at         TIMESTAMP,
  expires_at        TIMESTAMP,
  vacancies         INT,
  applicants        INT,
  min_exp           INT,
  max_exp           INT,
  career_level      TEXT,
  education_level   TEXT,
  salary_hidden     BOOLEAN,
  salary_min        INT,
  salary_max        INT,
  salary_currency   TEXT,
  salary_period     TEXT,
  job_categories    TEXT,
  skills            TEXT,
  work_types        TEXT,
  workplace         TEXT,
  description       TEXT,
  responsibilities  TEXT,
  requirements      TEXT,
  requirements_list TEXT,
  experience_band   TEXT,
  CONSTRAINT uq_stg_obt_job_link UNIQUE (link)
);

-- Cleaned copy of ods.obt_university. No key columns.
CREATE TABLE stg.obt_university (
  university                          TEXT,
  faculty                             TEXT,
  program_id                          INT,
  program_code                        TEXT,
  program_name                        TEXT,
  curriculum_year                     INT,
  degree_level                        TEXT,
  duration_years                      SMALLINT,
  program_total_credit_hours          INT,
  program_total_credit_source         TEXT,
  program_compulsory_credits_computed INT,
  course_code                         TEXT,
  course_name                         TEXT,
  course_description                  TEXT,
  description_source                  TEXT,
  course_type                         TEXT,
  requirement_group                   TEXT,
  semester                            SMALLINT,
  year_level                          SMALLINT,
  credit_hours                        NUMERIC(3,1),
  credit_source                       TEXT,
  lecture_hours                       NUMERIC(3,1),
  lab_hours                           NUMERIC(3,1),
  prerequisite_text                   TEXT,
  prerequisite_code                   TEXT,
  prerequisite_source                 TEXT,
  code_prefix                         TEXT,
  source_file                         TEXT,
  source_page                         INT,
  notes                               TEXT,
  data_origin                         TEXT
);

CREATE TABLE stg.bridge_rules (
  rule_type  TEXT,
  rule_key   TEXT,
  rule_value TEXT,
  notes      TEXT
);

-- One row per STG load: the numbers the load proved (ods rows = stg rows + rows removed on purpose).
-- Written by spark/common/postgres_sql.record_load_audit; read by the row-count checks and a dbt test.
CREATE TABLE stg.load_audit (
  stg_table          TEXT PRIMARY KEY,
  ods_table          TEXT NOT NULL,
  ods_rows           INT NOT NULL,
  removed_null_key   INT NOT NULL,
  removed_duplicates INT NOT NULL,
  stg_rows           INT NOT NULL,
  keep_where         TEXT,
  loaded_at          TIMESTAMP NOT NULL DEFAULT now()
);

-- The dimensions: distinct cleaned values, no surrogate keys, no Unknown rows (except the two bridge ones).
\i /docker-entrypoint-initdb.d/lib/stg_dims.sql

-- Helper tables. Not part of the model; they only turn free text into links.
-- They point at a job by its link and at a skill or role by the id of the bridge (not at generated keys).
CREATE TABLE stg.job_role (
  job_link TEXT PRIMARY KEY,               -- link of stg.dim_job
  role_id  INT NOT NULL                    -- role_key = role_id
);
CREATE TABLE stg.job_skills (
  job_link       TEXT NOT NULL,
  skill_id       INT NOT NULL,             -- skill_key of stg.dim_skill = the id of the bridge file
  match_strength NUMERIC(3,2) NOT NULL,
  PRIMARY KEY (job_link, skill_id)
);
CREATE TABLE stg.course_skills (
  university     TEXT NOT NULL,
  course_code    TEXT NOT NULL,
  skill_id       INT  NOT NULL,
  match_strength NUMERIC(3,2) NOT NULL,
  PRIMARY KEY (university, course_code, skill_id)
);
