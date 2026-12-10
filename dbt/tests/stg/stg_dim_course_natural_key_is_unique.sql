{{ config(tags=['stg']) }}
-- dim_course has no unique constraint (long descriptions), so the six natural columns are checked here.
select course_code, course_name, description_source, count(*) as n
from {{ source('stg','dim_course') }}
group by course_code, course_name, md5(coalesce(course_description,'')), description_source, prerequisite_code, code_prefix
having count(*) > 1
