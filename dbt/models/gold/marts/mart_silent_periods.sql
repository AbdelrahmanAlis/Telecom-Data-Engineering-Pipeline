/*
    mart_silent_periods (Q3) — Consecutive missing hours per (cell_key, scope).

    Each missing hour is classified FIRST as 'network_wide' (missing_share >=
    network_wide_missing_share) or 'cell', and islands are built per
    (cell_key, scope) using assign_hour_islands so a cell-level outage never
    inherits 'network_wide' from an adjacent feed-outage hour.
*/
with params as (
    select
        max(case when param = 'min_silent_hours'           then value::integer end) as min_silent_hours,
        max(case when param = 'network_wide_missing_share' then value::numeric end) as network_wide_missing_share
    from {{ ref('detection_params') }}
),

monitored_count as (
    select count(distinct cell_key)::numeric as total_cells
    from {{ ref('dim_cell') }}
),

hourly_share as (
    select
        m.ts_hour,
        count(*)::numeric / nullif(mc.total_cells, 0) as missing_share
    from {{ ref('missing_cell_hours') }} as m
    cross join monitored_count as mc
    group by m.ts_hour, mc.total_cells
),

tagged as (
    select
        m.cell_key,
        m.ts_hour,
        case
            when hs.missing_share >= p.network_wide_missing_share then 'network_wide'
            else 'cell'
        end as scope
    from {{ ref('missing_cell_hours') }} as m
    inner join hourly_share as hs
        on m.ts_hour = hs.ts_hour
    cross join params as p
),

islanded as (
    {{ assign_hour_islands('tagged', 'ts_hour', ['cell_key', 'scope']) }}
)

select
    i.cell_key,
    min(i.ts_hour)                                              as period_start,
    max(i.ts_hour)                                              as period_end,
    count(*)::integer                                           as n_hours,
    i.scope,
    (min(i.ts_hour) + (max(p.min_silent_hours) || ' hours')::interval)::timestamp as alert_ts
from islanded as i
cross join params as p
group by i.cell_key, i.scope, i.island_id
having count(*) >= max(p.min_silent_hours)
