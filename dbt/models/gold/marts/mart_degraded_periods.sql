/*
    mart_degraded_periods (Q2) — Consecutive degraded hours (gaps-and-islands).
    Uses shared macro assign_hour_islands.
    Keep periods with n_hours >= min_consecutive_hours.
*/
with params as (
    select value::integer as min_consecutive_hours
    from {{ ref('detection_params') }}
    where param = 'min_consecutive_hours'
),

degraded_hours as (
    select
        cell_key,
        ts_hour,
        erab_abnormal_releases,
        erab_releases_total,
        erab_drop_rate
    from {{ ref('fact_cell_hour') }}
    where degraded_hour = true
),

islanded as (
    {{ assign_hour_islands('degraded_hours', 'ts_hour', ['cell_key']) }}
)

select
    i.cell_key,
    min(i.ts_hour)                                              as period_start,
    max(i.ts_hour)                                              as period_end,
    count(*)::integer                                           as n_hours,
    sum(i.erab_abnormal_releases)::numeric
        / nullif(sum(i.erab_releases_total), 0)                 as avg_drop_rate,
    max(i.erab_drop_rate)                                       as peak_drop_rate,
    (min(i.ts_hour) + (max(p.min_consecutive_hours) || ' hours')::interval)::timestamp as alert_ts
from islanded as i
cross join params as p
group by i.cell_key, i.island_id
having count(*) >= max(p.min_consecutive_hours)
