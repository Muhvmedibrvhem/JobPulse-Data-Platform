{{ config(tags=['mart']) }}
-- A mart must not lose or duplicate rows of its fact. Returns the marts that do.
select * from (
select 'mart_job_postings' as mart, (select count(*) from {{ ref('mart_job_postings') }}) as mart_rows,
       (select count(*) from {{ source('dwh', 'fact_job_post') }}) as fact_rows
union all
select 'mart_course_catalog', (select count(*) from {{ ref('mart_course_catalog') }}),
       (select count(*) from {{ source('dwh', 'fact_program_course') }})
union all
select 'mart_program_role_fit', (select count(*) from {{ ref('mart_program_role_fit') }}),
       (select count(*) from {{ source('dwh', 'fact_program_role') }})
union all
select 'mart_skill_gap', (select count(*) from {{ ref('mart_skill_gap') }}),
       (select count(*) from {{ source('dwh', 'fact_skill_gap') }})
union all
select 'mart_program_summary', (select count(*) from {{ ref('mart_program_summary') }}),
       (select count(*) from {{ source('dwh', 'dim_program') }} where program_key > 0)
) x where mart_rows <> fact_rows