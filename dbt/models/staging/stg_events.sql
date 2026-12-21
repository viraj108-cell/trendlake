{{ config(materialized='view', tags=['daily']) }}

-- Every downstream date is the GH Archive file date, not the date in
-- created_at. A file is the unit that arrives and gets replaced, so keying on
-- it means a daily rebuild touches exactly the rows it owns, and it matches
-- how the archive's own day tables are cut. The two dates differ only for
-- events the archive picked up late; the stale_events audit check tracks how
-- often that happens.

select
    event_id,
    event_type,
    created_at,
    cast(timezone('UTC', file_hour) as date) as event_date,
    file_hour,
    actor_id,
    actor_login,
    repo_id,
    repo_name,
    org_id,
    action,
    ref_type
from {{ source('lake', 'bronze_events') }}
where event_id is not null
  and repo_id is not null
  and actor_id is not null
-- Ingest drops repeats within an hour. This drops the rarer case of the same
-- event landing in two different hourly files.
qualify row_number() over (partition by event_id order by file_hour) = 1
