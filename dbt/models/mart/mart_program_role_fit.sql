-- How well each role fits each program (data fit, or the manual prior when the role has fewer than 8 jobs).
select f.program_role_key, f.program_key, p.program_code, p.program_name, p.university, p.data_origin,
       f.role_key, r.role_name, r.domain as role_domain,
       f.data_fit, f.concept_fit, f.tool_fit, f.jobs_in_role, f.relevance, f.fit_source
from {{ source('dwh', 'fact_program_role') }} f
join {{ ref('int_program') }} p on p.program_key = f.program_key
join {{ source('dwh', 'dim_role') }} r on r.role_key = f.role_key