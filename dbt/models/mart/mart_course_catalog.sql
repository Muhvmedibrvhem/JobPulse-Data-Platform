-- One row per course of a program, with its university, term and how many skills it teaches.
select f.program_course_id, f.course_key, f.program_key, p.program_code, p.program_name,
       u.university, u.data_origin, u.data_origin = 'synthetic' as is_synthetic,
       fa.faculty, fa.degree_level, fa.duration_years,
       t.year_level, t.semester,
       c.course_code, c.course_name, c.description_source, c.prerequisite_code, c.code_prefix,
       f.curriculum_year, f.course_type, f.requirement_group, f.credit_hours, f.lecture_hours, f.lab_hours,
       coalesce(k.skills_count, 0) as skills_count, k.avg_match_strength
from {{ source('dwh', 'fact_program_course') }} f
left join {{ source('dwh', 'dim_program') }} p on p.program_key = f.program_key
left join {{ source('dwh', 'dim_university') }} u on u.university_key = f.university_key
left join {{ source('dwh', 'dim_faculty') }} fa on fa.faculty_key = f.faculty_key
left join {{ source('dwh', 'dim_term') }} t on t.term_key = f.term_key
left join {{ source('dwh', 'dim_course') }} c on c.course_key = f.course_key
left join (select course_key, count(*) as skills_count, round(avg(match_strength), 2) as avg_match_strength
           from {{ source('dwh', 'fact_course_skill') }} group by course_key) k on k.course_key = f.course_key