{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='event_date',
    tags=['daily']
) }}

-- One row per (repo, stargazer, day). Kept at this grain because "unique
-- stargazers over 7 days" cannot be summed from daily counts.

select
    event_date,
    repo_id,
    actor_id,
    min(created_at) as starred_at
from {{ ref('stg_events') }}
where event_type = 'WatchEvent'
  and event_date between date '{{ var("start_date") }}' and date '{{ var("end_date") }}'
group by 1, 2, 3
