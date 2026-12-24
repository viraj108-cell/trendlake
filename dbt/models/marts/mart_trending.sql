{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='as_of_date',
    tags=['weekly']
) }}

-- Fastest-rising repos for the 7 days ending on as_of_date, one row per repo
-- that cleared the minimums. Earlier editions stay in the table, which is what
-- the site's archive pages read.
--
-- "Rising" means rising against the repo's own recent past, not just large:
--
--   score = (stargazers this week - its usual week) / sqrt(usual week + prior)
--
-- The usual week is the mean of the complete weeks among the previous four.
-- The square root is the spread you would expect if stars arrived at random
-- at the usual rate, so the score reads as "how many surprises above normal".
-- The prior stops a repo going from 2 stars to 30 from outranking one going
-- from 2,000 to 4,000.
--
-- Week index: 0 is the 7 days ending on as_of_date, 1 the 7 days before that,
-- up to 4.

with bounds as (

    select
        {% if var('as_of', none) %}
            date '{{ var("as_of") }}'
        {% else %}
            (select max(event_date) from {{ ref('fct_repo_daily') }})
        {% endif %} as as_of_date

),

coverage as (

    select week_idx, count(*) as days_covered
    from (
        select distinct d.event_date,
               date_diff('day', d.event_date, b.as_of_date) // 7 as week_idx
        from {{ ref('fct_repo_daily') }} d
        cross join bounds b
        where d.event_date between b.as_of_date - 34 and b.as_of_date
    )
    group by 1

),

baseline_weeks as (

    -- A baseline week only counts if all 7 of its days are in the lake.
    select week_idx from coverage where week_idx between 1 and 4 and days_covered = 7

),

window_facts as (

    select
        (select coalesce(max(days_covered), 0) from coverage where week_idx = 0) as window_days_covered,
        (select count(*) from baseline_weeks) as baseline_weeks,
        (select coalesce(sum(days_covered), 0) from coverage) as lookback_days_covered

),

stars as (

    select
        s.repo_id,
        s.actor_id,
        s.starred_at,
        date_diff('day', s.event_date, b.as_of_date) // 7 as week_idx
    from {{ ref('fct_stars') }} s
    cross join bounds b
    where s.event_date between b.as_of_date - 34 and b.as_of_date

),

weekly as (

    select repo_id, week_idx, count(distinct actor_id) as stargazers
    from stars
    group by 1, 2

),

candidates as (

    select repo_id, stargazers as stargazers_7d
    from weekly
    where week_idx = 0 and stargazers >= {{ var('min_stargazers') }}

),

baseline as (

    select w.repo_id, sum(w.stargazers) as baseline_total
    from weekly w
    join baseline_weeks using (week_idx)
    group by 1

),

history as (

    -- Five weekly counts, oldest first, zero-filled, for the sparkline.
    select
        c.repo_id,
        list(coalesce(w.stargazers, 0) order by i.week_idx desc) as weekly_stargazers
    from candidates c
    cross join (select unnest(range(5)) as week_idx) i
    left join weekly w on w.repo_id = c.repo_id and w.week_idx = i.week_idx
    group by 1

),

actor_activity as (

    select a.actor_id, sum(a.events - a.star_events) as other_events
    from {{ ref('fct_actor_daily') }} a
    cross join bounds b
    where a.event_date between b.as_of_date - 34 and b.as_of_date
    group by 1

),

stargazer_mix as (

    -- Share of this week's stargazers with no public activity in the last
    -- five weeks other than starring. Bought stars come from accounts like
    -- that; a share near 1 is the signature of a star campaign.
    select
        s.repo_id,
        count(distinct s.actor_id) filter (where coalesce(a.other_events, 0) = 0)
            / count(distinct s.actor_id)::double as star_only_share
    from stars s
    left join actor_activity a using (actor_id)
    where s.week_idx = 0
    group by 1

),

peak as (

    select repo_id, max(stars_in_hour) as peak_hour_stars
    from (
        select repo_id, date_trunc('hour', starred_at) as star_hour, count(*) as stars_in_hour
        from stars
        where week_idx = 0
        group by 1, 2
    )
    group by 1

),

activity as (

    select
        d.repo_id,
        arg_max(d.repo_name, d.event_date) as repo_name,
        sum(d.forks) as forks_7d,
        sum(d.pushes) as pushes_7d,
        sum(d.prs_opened) as prs_opened_7d,
        sum(d.active_actors) as actor_days_7d
    from {{ ref('fct_repo_daily') }} d
    cross join bounds b
    where d.event_date between b.as_of_date - 6 and b.as_of_date
    group by 1

),

first_seen as (

    select d.repo_id, min(d.event_date) as first_seen_date
    from {{ ref('fct_repo_daily') }} d
    cross join bounds b
    where d.event_date between b.as_of_date - 34 and b.as_of_date
    group by 1

),

scored as (

    select
        b.as_of_date,
        b.as_of_date - 6 as window_start,
        f.window_days_covered,
        f.baseline_weeks,
        f.lookback_days_covered,
        c.repo_id,
        a.repo_name,
        c.stargazers_7d,
        case when f.baseline_weeks > 0
             then coalesce(bl.baseline_total, 0) / f.baseline_weeks::double
        end as baseline_weekly,
        m.star_only_share,
        p.peak_hour_stars / c.stargazers_7d::double as peak_hour_share,
        a.forks_7d,
        a.pushes_7d,
        a.prs_opened_7d,
        fs.first_seen_date,
        h.weekly_stargazers
    from candidates c
    cross join bounds b
    cross join window_facts f
    join activity a using (repo_id)
    join stargazer_mix m using (repo_id)
    join peak p using (repo_id)
    join history h using (repo_id)
    join first_seen fs using (repo_id)
    left join baseline bl using (repo_id)

),

flagged as (

    select
        *,
        (stargazers_7d - coalesce(baseline_weekly, 0))
            / sqrt(coalesce(baseline_weekly, 0) + {{ var('score_prior') }}) as score,
        first_seen_date >= window_start and baseline_weeks > 0 as is_new,
        -- "No other activity recently" means nothing until there is a recently
        -- to look back over, so the filter stays off on a young lake.
        star_only_share >= {{ var('held_back_star_only_share') }}
            and lookback_days_covered >= {{ var('held_back_min_days') }} as is_held_back
    from scored

)

select
    as_of_date,
    window_start,
    window_days_covered,
    baseline_weeks,
    lookback_days_covered,
    case when not is_held_back
         then row_number() over (
             partition by is_held_back
             order by score desc, stargazers_7d desc, repo_id
         )
    end as rank,
    repo_id,
    repo_name,
    stargazers_7d,
    baseline_weekly,
    score,
    is_new,
    is_held_back,
    star_only_share,
    peak_hour_share,
    forks_7d,
    pushes_7d,
    prs_opened_7d,
    weekly_stargazers,
    now() as built_at
from flagged
-- Not rising, not listed: a repo has to beat its usual week by a clear margin.
where score >= {{ var('min_score') }}
