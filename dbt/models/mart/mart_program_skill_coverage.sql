-- University side: how strongly each program teaches each skill (best course: match x type factor).
select pc.program_key, p.program_code, p.program_name, p.university, p.data_origin,
       cs.skill_key, s.skill_name, s.skill_level, s.domain, s.domain = 'soft' as is_soft,
       round(max(cs.match_strength * case pc.course_type when 'compulsory' then 1.0 when 'elective' then 0.6
                                                          when 'project' then 0.3 else 0.6 end), 2) as coverage_weight,
       count(distinct pc.course_key) as course_count,
       max(case when cs.match_strength >= 0.5 then 1 else 0 end) = 1 as has_primary_evidence
from {{ source('dwh', 'fact_program_course') }} pc
join {{ source('dwh', 'fact_course_skill') }} cs on cs.course_key = pc.course_key
join {{ ref('int_program') }} p on p.program_key = pc.program_key
join {{ source('dwh', 'dim_skill') }} s on s.skill_key = cs.skill_key
group by pc.program_key, p.program_code, p.program_name, p.university, p.data_origin,
         cs.skill_key, s.skill_name, s.skill_level, s.domain