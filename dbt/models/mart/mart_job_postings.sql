-- One row per job posting, with everything a dashboard filter needs.
select f.job_post_id, f.job_key, j.job_id, j.title, j.link, j.job_categories, j.skills as listed_skills,
       r.role_name, r.domain as role_domain, f.role_key <> -1 as has_role,
       c.company, c.company_link,
       l.full_location, l.country, l.region, l.city,
       w.work_types, w.workplace,
       a.education_level, a.exp_level, a.experience_band, f.min_exp, f.max_exp,
       f.vacancies, f.applicants,
       f.salary_min is not null as salary_shown, s.salary_currency, s.salary_period, f.salary_min, f.salary_max,
       pd.full_date as posted_date, ed.full_date as expires_date, sd.full_date as scraped_date,
       coalesce(k.skills_count, 0) as skills_count
from {{ source('dwh', 'fact_job_post') }} f
left join {{ source('dwh', 'dim_job') }} j on j.job_key = f.job_key
left join {{ source('dwh', 'dim_role') }} r on r.role_key = f.role_key
left join {{ source('dwh', 'dim_company') }} c on c.company_key = f.company_key
left join {{ source('dwh', 'dim_location') }} l on l.location_key = f.location_key
left join {{ source('dwh', 'dim_work') }} w on w.work_key = f.work_key
left join {{ source('dwh', 'dim_applicant_level') }} a on a.applicant_key = f.applicant_key
left join {{ source('dwh', 'dim_salary_terms') }} s on s.salary_key = f.salary_key
left join {{ source('dwh', 'dim_date') }} pd on pd.date_key = f.posted_date_key
left join {{ source('dwh', 'dim_date') }} ed on ed.date_key = f.expired_date_key
left join {{ source('dwh', 'dim_date') }} sd on sd.date_key = f.scraped_date_key
left join (select job_key, count(*) as skills_count from {{ source('dwh', 'fact_job_skill') }} group by job_key) k
       on k.job_key = f.job_key