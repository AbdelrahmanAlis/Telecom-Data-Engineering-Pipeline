/*
    mart_capacity_risk (Q4) — Weekly busy-hour PRB utilization risk.

    Uses full 7-day weeks only (ignores partial weeks).
    Flags a cell when:
      1. weekly_busy_hour_util >= capacity_util_threshold, OR
      2. utilization rose in each of the last capacity_growth_weeks (3) weeks
         with total relative growth >= capacity_growth_min_rel.
    Outputs the FIRST week each cell became flagged (alert_ts = end of that week).
*/
with params as (
    select
        max(case when param = 'capacity_util_threshold' then value::numeric end) as util_threshold,
        max(case when param = 'capacity_growth_weeks'   then value::integer end) as growth_weeks,
        max(case when param = 'capacity_growth_min_rel' then value::numeric end) as growth_min_rel
    from {{ ref('detection_params') }}
),

full_weeks as (
    select
        cell_key,
        date_trunc('week', day_date)::date as week_start,
        avg(busy_hour_prb_util)            as weekly_busy_hour_util
    from {{ ref('mart_cell_day_kpis') }}
    group by cell_key, date_trunc('week', day_date)::date
    having count(*) = 7
),

lagged as (
    select
        cell_key,
        week_start,
        weekly_busy_hour_util as u0,
        lag(weekly_busy_hour_util, 1) over w as u1,
        lag(weekly_busy_hour_util, 2) over w as u2,
        lag(weekly_busy_hour_util, 3) over w as u3
    from full_weeks
    window w as (partition by cell_key order by week_start)
),

flagged as (
    select
        l.cell_key,
        l.week_start,
        l.u0 as weekly_busy_hour_util,
        (l.u0 - l.u3) / nullif(l.u3, 0) as growth_rel_3w,
        (l.u0 >= p.util_threshold) as is_high_util,
        (
            l.u1 is not null
            and l.u2 is not null
            and l.u3 is not null
            and l.u0 > l.u1
            and l.u1 > l.u2
            and l.u2 > l.u3
            and ((l.u0 - l.u3) / nullif(l.u3, 0)) >= p.growth_min_rel
        ) as is_sustained_growth
    from lagged as l
    cross join params as p
),

first_flag as (
    select
        cell_key,
        week_start,
        weekly_busy_hour_util,
        growth_rel_3w,
        case
            when is_high_util and is_sustained_growth then 'high_utilization_and_growth'
            when is_high_util                         then 'high_utilization'
            else 'sustained_growth'
        end as risk_reason,
        (week_start + interval '7 days')::timestamp as alert_ts,
        row_number() over (partition by cell_key order by week_start) as rn
    from flagged
    where is_high_util or is_sustained_growth
)

select
    cell_key,
    week_start,
    weekly_busy_hour_util,
    growth_rel_3w,
    risk_reason,
    alert_ts
from first_flag
where rn = 1
