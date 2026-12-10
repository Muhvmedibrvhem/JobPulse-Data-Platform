-- Step 2 checks. Run in DBeaver, connected to the database jobpulse_ods.
-- The numbers in the comments are for the DIRTY files used in the project; jobs = rows of your jobs file.

-- 1) Row counts
SELECT 'obt_job' AS tbl, count(*) FROM ods.obt_job            -- = rows of jobs_one_big_table.csv
UNION ALL SELECT 'obt_university', count(*) FROM ods.obt_university  -- 3071
UNION ALL SELECT 'skill', count(*) FROM ods.skill                    -- 290
UNION ALL SELECT 'role', count(*) FROM ods.role                      -- 43
UNION ALL SELECT 'bridge_rules', count(*) FROM ods.bridge_rules;     -- 103

-- 2) Every row knows where it came from and when
SELECT _source_file, count(*) AS rows, min(_ingested_at) AS first_loaded, max(_ingested_at) AS last_loaded
FROM (SELECT _source_file, _ingested_at FROM ods.obt_job
      UNION ALL SELECT _source_file, _ingested_at FROM ods.obt_university
      UNION ALL SELECT _source_file, _ingested_at FROM ods.skill
      UNION ALL SELECT _source_file, _ingested_at FROM ods.role
      UNION ALL SELECT _source_file, _ingested_at FROM ods.bridge_rules) t
GROUP BY _source_file ORDER BY 1;

-- 3) The dirt arrived as it is (ODS does not clean anything)
SELECT count(*) AS skill_rows, count(DISTINCT skill_id) AS distinct_skill_ids FROM ods.skill;  -- 290 and 286
SELECT skill_level, count(*) FROM ods.skill GROUP BY 1 ORDER BY 2 DESC;      -- Concept / concept / CONCEPT / Tool / tool / TOOL / soft ...
SELECT count(*) - count(DISTINCT (to_jsonb(t) - '_ingested_at' - '_source_file')) AS fully_duplicated_rows
FROM ods.obt_university t;                                                    -- 30

-- 4) The long text columns were not cut and line breaks survived
SELECT max(length(description)) AS longest_description,
       count(*) FILTER (WHERE description LIKE E'%\n%') AS descriptions_with_line_breaks
FROM ods.obt_job;

-- 5) Links are unique in the jobs table (the unique index would have stopped the load otherwise)
SELECT count(*) AS rows, count(DISTINCT link) AS distinct_links, count(*) FILTER (WHERE link IS NULL) AS null_links FROM ods.obt_job;
