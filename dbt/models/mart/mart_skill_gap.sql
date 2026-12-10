-- The table the dashboard reads: for a program and a role that fits it, what the market asks and what is taught.
-- is_latest_snapshot: the dashboard filters on it (one snapshot is added for every day with new jobs).
-- gap_rank 1 = the biggest gap of that program and role. is_soft lets the dashboard hide soft skills.
select g.skill_gap_key, g.snapshot_date_key, d.full_date as snapshot_date,
       g.program_key, p.program_code, p.program_name, p.university, p.data_origin,
       g.role_key, r.role_name, pr.relevance as role_relevance,
       g.skill_key, s.skill_name, s.skill_level, s.domain, s.domain = 'soft' as is_soft,
       g.jobs_requesting, g.demand_pct, g.coverage_weight, g.course_count, g.gap_score, g.gap_status,
       g.low_sample, g.has_primary_evidence,
       g.snapshot_date_key = max(g.snapshot_date_key) over () as is_latest_snapshot,
       row_number() over (partition by g.snapshot_date_key, g.program_key, g.role_key
                          order by g.gap_score desc, g.demand_pct desc, s.skill_name) as gap_rank
from {{ source('dwh', 'fact_skill_gap') }} g
join {{ ref('int_program') }} p on p.program_key = g.program_key
join {{ source('dwh', 'dim_role') }} r on r.role_key = g.role_key
join {{ source('dwh', 'dim_skill') }} s on s.skill_key = g.skill_key
join {{ source('dwh', 'dim_date') }} d on d.date_key = g.snapshot_date_key
left join {{ source('dwh', 'fact_program_role') }} pr on pr.program_key = g.program_key and pr.role_key = g.role_key