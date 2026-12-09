/*
    Singular test: period invariants on mart_degraded_periods.
    1. period_end >= period_start
    2. n_hours == hours between start and end inclusive
    3. Periods of the same cell never overlap
*/
with ordered as (
    select
        cell_key,
        period_start,
        period_end,
        n_hours,
        lag(period_end) over (partition by cell_key order by period_start) as prev_end
    from {{ ref('mart_degraded_periods') }}
)

select *
from ordered
where period_end < period_start
   or n_hours != (extract(epoch from (period_end - period_start))::bigint / 3600 + 1)
   or (prev_end is not null and period_start <= prev_end)
