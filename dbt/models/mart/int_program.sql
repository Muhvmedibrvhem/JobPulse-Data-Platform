{{ config(materialized='ephemeral') }}
-- One row per real program with its university and faculty (taken from the program's courses).
select p.program_key, p.program_code, p.program_name, p.program_total_credit_hours,
       u.university, u.data_origin, f.faculty, f.degree_level, f.duration_years,
       pc.universities_in_program
from {{ source('dwh', 'dim_program') }} p
left join (select program_key, min(university_key) as university_key, min(faculty_key) as faculty_key,
                  count(distinct university_key) as universities_in_program
           from {{ source('dwh', 'fact_program_course') }} group by program_key) pc on pc.program_key = p.program_key
left join {{ source('dwh', 'dim_university') }} u on u.university_key = pc.university_key
left join {{ source('dwh', 'dim_faculty') }} f on f.faculty_key = pc.faculty_key
where p.program_key > 0