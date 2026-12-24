{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='event_date',
    tags=['daily']
) }}

-- One row per repo per day. unique_key is the day on purpose: delete+insert
-- then replaces whole days, so re-running a day is idempotent.

select
    event_date,
    repo_id,
    arg_max(repo_name, created_at) as repo_name,
    count(*) as events,
    count(distinct actor_id) as active_actors,
    count(distinct actor_id) filter (where event_type = 'WatchEvent') as stargazers,
    count(*) filter (where event_type = 'ForkEvent') as forks,
    count(*) filter (where event_type = 'PushEvent') as pushes,
    count(*) filter (where event_type = 'PullRequestEvent' and action = 'opened') as prs_opened,
    count(*) filter (where event_type = 'IssuesEvent' and action = 'opened') as issues_opened,
    count(*) filter (where event_type = 'ReleaseEvent') as releases
from {{ ref('stg_events') }}
where event_date between date '{{ var("start_date") }}' and date '{{ var("end_date") }}'
group by 1, 2
