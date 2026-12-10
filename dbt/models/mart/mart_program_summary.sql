-- One row per program: what it teaches and how big its gaps are (soft skills left out of the gap numbers).
with courses as (
  select program_key, count(distinct course_key) as courses, sum(credit_hours) as credit_hours_total,
         count(distinct course_key) filter (where course_type = 'compulsory') as compulsory_courses
  from {{ source('dwh', 'fact_program_course') }} group by program_key),
coverage as (
  select program_key,
         count(*) filter (where not is_soft and coverage_weight >= 0.6) as skills_covered,
         count(*) filter (where not is_soft and coverage_weight < 0.6) as skills_partly_covered
  from {{ ref('mart_program_skill_coverage') }} group by program_key),
roles as (
  select program_key, count(*) filter (where relevance = 'primary') as primary_roles,
         count(*) filter (where relevance = 'secondary') as secondary_roles
  from {{ source('dwh', 'fact_program_role') }} group by program_key),
gaps as (
    select program_key, count(distinct skill_key) filter (where gap_status = 'gap') as gap_skills,
         round(avg(gap_score), 2) as avg_gap_score
  from {{ ref('mart_skill_gap') }}
  where not is_soft and snapshot_date_key = (select max(snapshot_date_key) from {{ ref('mart_skill_gap') }})
  group by program_key)
select p.program_key, p.program_code, p.program_name, p.university, p.data_origin, p.faculty, p.degree_level,
       p.program_total_credit_hours,
       coalesce(c.courses, 0) as courses, c.credit_hours_total, coalesce(c.compulsory_courses, 0) as compulsory_courses,
       coalesce(v.skills_covered, 0) as skills_covered, coalesce(v.skills_partly_covered, 0) as skills_partly_covered,
       coalesce(r.primary_roles, 0) as primary_roles, coalesce(r.secondary_roles, 0) as secondary_roles,
       coalesce(g.gap_skills, 0) as gap_skills, g.avg_gap_score
from {{ ref('int_program') }} p
left join courses c on c.program_key = p.program_key
left join coverage v on v.program_key = p.program_key
left join roles r on r.program_key = p.program_key
left join gaps g on g.program_key = p.program_key

