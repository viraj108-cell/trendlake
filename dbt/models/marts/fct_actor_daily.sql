{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='event_date',
    tags=['daily']
) }}

-- One row per account per day. The trending mart uses it to ask "did this
-- stargazer do anything on GitHub recently other than star things?".

select
    event_date,
    actor_id,
    count(*) as events,
    count(*) filter (where event_type = 'WatchEvent') as star_events
from {{ ref('stg_events') }}
where event_date between date '{{ var("start_date") }}' and date '{{ var("end_date") }}'
group by 1, 2
