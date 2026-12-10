-- One row per role: how many jobs, how popular, how much it pays (when shown). Roles with no job are kept (jobs = 0).
with total as (select count(*) as n_all from {{ source('dwh', 'fact_job_post') }})
select r.role_key, r.role_name, r.domain as role_domain,
       count(f.job_key) as jobs,
       round(100.0 * count(f.job_key) / nullif(t.n_all, 0), 2) as share_of_all_jobs_pct,
       count(f.job_key) < 8 as low_sample,
       round(avg(f.applicants), 1) as avg_applicants,
       round(avg(f.vacancies), 1) as avg_vacancies,
       count(f.salary_min) as jobs_with_salary,
       round(avg(f.salary_min)) as avg_salary_min,
       round(avg(f.salary_max)) as avg_salary_max
from {{ source('dwh', 'dim_role') }} r
cross join total t
left join {{ source('dwh', 'fact_job_post') }} f on f.role_key = r.role_key
where r.role_key > 0
group by r.role_key, r.role_name, r.domain, t.n_all