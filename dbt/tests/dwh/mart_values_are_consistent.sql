{{ config(tags=['mart']) }}
-- Impossible numbers in the dashboard tables, and the one gap formula checked again.
select 'demand_pct outside 0-100' as problem, skill_gap_key::text as id from {{ ref('mart_skill_gap') }}
  where demand_pct < 0 or demand_pct > 100
union all
select 'coverage_weight outside 0-1', skill_gap_key::text from {{ ref('mart_skill_gap') }}
  where coverage_weight < 0 or coverage_weight > 1
union all
select 'gap_score differs from demand_pct x (1 - coverage_weight)', skill_gap_key::text from {{ ref('mart_skill_gap') }}
  where abs(gap_score - demand_pct * (1 - coverage_weight)) > 0.05
union all
select 'a program has courses of more than one university', program_key::text from {{ ref('int_program') }}
  where universities_in_program <> 1
union all
select 'a real key is -1 in the gap table', skill_gap_key::text from {{ source('dwh', 'fact_skill_gap') }}
  where program_key = -1 or role_key = -1 or skill_key = -1