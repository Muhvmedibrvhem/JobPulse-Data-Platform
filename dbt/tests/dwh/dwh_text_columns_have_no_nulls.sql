{{ config(tags=['dwh']) }}
-- No DWH dimension holds a NULL in a TEXT column (STG writes 'Not stated'; the Unknown rows are seeded the same way).
-- Numbers, dates and true/false may be NULL. Returns every (dimension, column) that has NULLs.
{% set tables = ['dim_job', 'dim_company', 'dim_location', 'dim_applicant_level', 'dim_salary_terms', 'dim_work', 'dim_date',
                 'dim_university', 'dim_faculty', 'dim_program', 'dim_course', 'dim_term', 'dim_skill', 'dim_role'] %}
select cast(null as text) as table_name, cast(null as text) as column_name, cast(0 as bigint) as null_rows where false
{% if execute %}
  {% set found = run_query("select table_name, column_name from information_schema.columns where table_schema = '" ~ source('dwh', 'dim_job').schema ~ "' and data_type = 'text' and table_name in ('" ~ tables | join("','") ~ "') order by 1, 2") %}
  {% for row in found.rows %}
union all
select '{{ row[0] }}', '{{ row[1] }}', count(*) from {{ source('dwh', row[0]) }} where "{{ row[1] }}" is null having count(*) > 0
  {% endfor %}
{% endif %}
