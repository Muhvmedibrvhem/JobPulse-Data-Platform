{{ config(tags=['dwh']) }}
-- Returns a DWH dimension that does not have exactly one Unknown row (key -1). The STG dimensions have none.
select t, n from (
  select 'dim_job' t, count(*) n from {{ source('dwh','dim_job') }} where job_key = -1 union all
  select 'dim_company', count(*) from {{ source('dwh','dim_company') }} where company_key = -1 union all
  select 'dim_location', count(*) from {{ source('dwh','dim_location') }} where location_key = -1 union all
  select 'dim_applicant_level', count(*) from {{ source('dwh','dim_applicant_level') }} where applicant_key = -1 union all
  select 'dim_salary_terms', count(*) from {{ source('dwh','dim_salary_terms') }} where salary_key = -1 union all
  select 'dim_work', count(*) from {{ source('dwh','dim_work') }} where work_key = -1 union all
  select 'dim_date', count(*) from {{ source('dwh','dim_date') }} where date_key = -1 union all
  select 'dim_university', count(*) from {{ source('dwh','dim_university') }} where university_key = -1 union all
  select 'dim_faculty', count(*) from {{ source('dwh','dim_faculty') }} where faculty_key = -1 union all
  select 'dim_program', count(*) from {{ source('dwh','dim_program') }} where program_key = -1 union all
  select 'dim_course', count(*) from {{ source('dwh','dim_course') }} where course_key = -1 union all
  select 'dim_term', count(*) from {{ source('dwh','dim_term') }} where term_key = -1 union all
  select 'dim_skill', count(*) from {{ source('dwh','dim_skill') }} where skill_key = -1 union all
  select 'dim_role', count(*) from {{ source('dwh','dim_role') }} where role_key = -1
) x where n <> 1
