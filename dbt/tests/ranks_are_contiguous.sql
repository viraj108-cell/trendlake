{{ config(tags=['weekly']) }}

-- Within an edition the ranked repos must be numbered 1..n with no gaps, and
-- a held-back repo must never carry a rank.

select as_of_date, 'gap in ranks' as problem
from {{ ref('mart_trending') }}
where not is_held_back
group by 1
having count(*) <> max(rank) or min(rank) <> 1

union all

select as_of_date, 'held-back repo has a rank' as problem
from {{ ref('mart_trending') }}
where is_held_back and rank is not null
