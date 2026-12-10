{{ config(tags=['stg']) }}
-- A descriptive TEXT column of STG must never be NULL: the cleaning writes 'Not stated' (see stg_cleaning.fill_not_stated).
-- Returns every (table, column) that still has NULLs. Columns that are not filled on purpose are listed in `skip`.
-- It reads the column list from the database, so a new column is checked without editing this file.
{% set tables = ['obt_job', 'obt_university', 'bridge_rules', 'dim_job', 'dim_company', 'dim_location', 'dim_applicant_level',
                 'dim_salary_terms', 'dim_work', 'dim_university', 'dim_faculty', 'dim_program', 'dim_course', 'dim_skill', 'dim_role'] %}
{% set skip = ['link', 'run_id', 'university', 'course_code', 'course_name', 'course_type', 'rule_type', 'rule_key'] %}
select cast(null as text) as table_name, cast(null as text) as column_name, cast(0 as bigint) as null_rows where false
{% if execute %}
  {% set found = run_query("select table_name, column_name from information_schema.columns where table_schema = '" ~ source('stg', 'obt_job').schema ~ "' and data_type = 'text' and table_name in ('" ~ tables | join("','") ~ "') and column_name not in ('" ~ skip | join("','") ~ "') order by 1, 2") %}
  {% for row in found.rows %}
union all
select '{{ row[0] }}', '{{ row[1] }}', count(*) from {{ source('stg', row[0]) }} where "{{ row[1] }}" is null having count(*) > 0
  {% endfor %}
{% endif %}
