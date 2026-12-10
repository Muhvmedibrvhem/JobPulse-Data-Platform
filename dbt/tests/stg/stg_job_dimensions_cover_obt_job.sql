{{ config(tags=['stg']) }}
-- Every job must find its row in every job dimension (NULL-safe). Returns the jobs that miss one.
-- A value that is 'Not stated' counts as missing: a job with nothing stated for a dimension has no row there (the DWH uses -1).
select j.link, 'company' as missing from {{ source('stg','obt_job') }} j
  where (nullif(j.company, 'Not stated') is not null or nullif(j.company_link, 'Not stated') is not null or nullif(j.logo, 'Not stated') is not null)
  and not exists (select 1 from {{ source('stg','dim_company') }} d where d.company is not distinct from j.company
      and d.company_link is not distinct from j.company_link and d.logo is not distinct from j.logo)
union all
select j.link, 'location' from {{ source('stg','obt_job') }} j
  where nullif(j.location, 'Not stated') is not null
  and not exists (select 1 from {{ source('stg','dim_location') }} d where d.full_location = j.location)
union all
select j.link, 'applicant_level' from {{ source('stg','obt_job') }} j
  where (nullif(j.education_level, 'Not stated') is not null or nullif(coalesce(j.career_level, j.exp_level), 'Not stated') is not null or nullif(j.experience_band, 'Not stated') is not null)
  and not exists (select 1 from {{ source('stg','dim_applicant_level') }} d where d.education_level is not distinct from j.education_level
      and d.exp_level is not distinct from coalesce(j.career_level, j.exp_level)
      and d.experience_band is not distinct from j.experience_band)
union all
select j.link, 'salary_terms' from {{ source('stg','obt_job') }} j
  where (j.salary_hidden is not null or nullif(j.salary_currency, 'Not stated') is not null or nullif(j.salary_period, 'Not stated') is not null)
  and not exists (select 1 from {{ source('stg','dim_salary_terms') }} d where d.salary_hidden is not distinct from j.salary_hidden
      and d.salary_currency is not distinct from j.salary_currency and d.salary_period is not distinct from j.salary_period)
union all
select j.link, 'work' from {{ source('stg','obt_job') }} j
  where (nullif(j.work_types, 'Not stated') is not null or nullif(j.workplace, 'Not stated') is not null)
  and not exists (select 1 from {{ source('stg','dim_work') }} d where d.work_types is not distinct from j.work_types
      and d.workplace is not distinct from j.workplace)
union all
select j.link, 'job' from {{ source('stg','obt_job') }} j
  where not exists (select 1 from {{ source('stg','dim_job') }} d where d.link = j.link)
