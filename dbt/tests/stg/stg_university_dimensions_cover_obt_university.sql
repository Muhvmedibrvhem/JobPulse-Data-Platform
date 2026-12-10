{{ config(tags=['stg']) }}
-- Every course row must find its row in every university dimension (NULL-safe). Returns the rows that miss one.
-- A value that is 'Not stated' counts as missing (the DWH uses -1).
select u.university, u.course_code, 'university' as missing from {{ source('stg','obt_university') }} u
  where u.university is not null
  and not exists (select 1 from {{ source('stg','dim_university') }} d where d.university = u.university)
union all
select u.university, u.course_code, 'faculty' from {{ source('stg','obt_university') }} u
  where (nullif(u.faculty, 'Not stated') is not null or nullif(u.degree_level, 'Not stated') is not null or u.duration_years is not null)
  and not exists (select 1 from {{ source('stg','dim_faculty') }} d where d.faculty is not distinct from u.faculty
      and d.degree_level is not distinct from u.degree_level and d.duration_years is not distinct from u.duration_years)
union all
select u.university, u.course_code, 'program' from {{ source('stg','obt_university') }} u
  where u.program_id is not null
  and not exists (select 1 from {{ source('stg','dim_program') }} d where d.program_id = u.program_id)
union all
select u.university, u.course_code, 'term' from {{ source('stg','obt_university') }} u
  where (u.year_level is not null or u.semester is not null)
  and not exists (select 1 from {{ source('stg','dim_term') }} d where d.year_level is not distinct from u.year_level
      and d.semester is not distinct from u.semester)
union all
select u.university, u.course_code, 'course' from {{ source('stg','obt_university') }} u
  where not exists (select 1 from {{ source('stg','dim_course') }} d where d.course_code is not distinct from u.course_code
      and d.course_name is not distinct from u.course_name and d.course_description is not distinct from u.course_description
      and d.description_source is not distinct from u.description_source and d.prerequisite_code is not distinct from u.prerequisite_code
      and d.code_prefix is not distinct from u.code_prefix)
