-- Market side: for each role and skill, how many of the role's jobs ask for it.
with role_jobs as (
  select role_key, count(*) as jobs_in_role from {{ source('dwh', 'fact_job_post') }} where role_key <> -1 group by role_key)
select jp.role_key, r.role_name, js.skill_key, s.skill_name, s.skill_level, s.skill_type, s.domain, s.parent_skill_name,
       s.domain = 'soft' as is_soft,
       count(distinct jp.job_key) as jobs_requesting, rj.jobs_in_role,
       round(100.0 * count(distinct jp.job_key) / rj.jobs_in_role, 2) as demand_pct,
       round(avg(js.match_strength), 2) as avg_match_strength,
       rj.jobs_in_role < 8 as low_sample
from {{ source('dwh', 'fact_job_post') }} jp
join {{ source('dwh', 'fact_job_skill') }} js on js.job_key = jp.job_key
join role_jobs rj on rj.role_key = jp.role_key
join {{ source('dwh', 'dim_role') }} r on r.role_key = jp.role_key
join {{ source('dwh', 'dim_skill') }} s on s.skill_key = js.skill_key
where jp.role_key <> -1
group by jp.role_key, r.role_name, js.skill_key, s.skill_name, s.skill_level, s.skill_type, s.domain,
         s.parent_skill_name, rj.jobs_in_role