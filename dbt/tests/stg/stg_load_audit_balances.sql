{{ config(tags=['stg']) }}
-- Rows that went missing between ODS and STG: ods_rows must equal stg_rows + the rows removed on purpose.
select stg_table, ods_rows, stg_rows, removed_null_key, removed_duplicates
from {{ source('stg','load_audit') }}
where ods_rows <> stg_rows + removed_null_key + removed_duplicates