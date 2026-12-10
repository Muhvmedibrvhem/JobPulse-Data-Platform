{{ config(tags=['stg']) }}
-- Rows with impossible values.
select 'obt_job: salary_min > salary_max' as problem, link as id from {{ source('stg','obt_job') }} where salary_min > salary_max
union all
select 'obt_job: min_exp > max_exp', link from {{ source('stg','obt_job') }} where min_exp > max_exp
union all
select 'obt_job: negative vacancies or applicants', link from {{ source('stg','obt_job') }} where vacancies < 0 or applicants < 0
union all
select 'obt_job: expires before posted', link from {{ source('stg','obt_job') }} where expires_at < posted_at
union all
select 'obt_university: credit hours outside 0-12', university || '/' || course_code from {{ source('stg','obt_university') }} where credit_hours < 0 or credit_hours > 12
union all
select 'obt_university: semester outside 1-12', university || '/' || course_code from {{ source('stg','obt_university') }} where semester < 1 or semester > 12
union all
select 'job_skills: strength outside 0.50-1.00', job_link from {{ source('stg','job_skills') }} where match_strength < 0.5 or match_strength > 1
union all
select 'course_skills: strength outside 0.30-1.00', university || '/' || course_code from {{ source('stg','course_skills') }} where match_strength < 0.3 or match_strength > 1
