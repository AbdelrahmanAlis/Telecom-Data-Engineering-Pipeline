/*
    eval_false_alarms — Cell-level detector alerts with NO overlapping mapped incident.
    Note: silent_periods with scope = 'network_wide' are excluded here (they represent
    feed/pipeline outages, not cell-level false alarms, and are reported separately in eval_summary).
*/
with cell_alerts as (
    select
        'degraded_periods' as detector,
        cell_key,
        period_start       as alert_start,
        period_end + interval '1 hour' as alert_end_exclusive,
        alert_ts
    from {{ ref('mart_degraded_periods') }}

    union all

    select
        'silent_periods' as detector,
        cell_key,
        period_start     as alert_start,
        period_end + interval '1 hour' as alert_end_exclusive,
        alert_ts
    from {{ ref('mart_silent_periods') }}
    where scope = 'cell'

    union all

    select
        'capacity_risk' as detector,
        cell_key,
        week_start::timestamp as alert_start,
        (week_start + interval '7 days')::timestamp as alert_end_exclusive,
        alert_ts
    from {{ ref('mart_capacity_risk') }}

    union all

    select
        'config_change_impact' as detector,
        cell_key,
        change_date::timestamp as alert_start,
        (change_date::timestamp + interval '1 day') as alert_end_exclusive,
        alert_ts
    from {{ ref('mart_config_change_impact') }}
    where verdict = 'degraded'
),

mapped_windows as (
    select
        m.detector,
        w.cell_key,
        w.window_start,
        w.window_end_exclusive
    from {{ ref('incident_windows') }} as w
    inner join {{ ref('incident_detector_map') }} as m
        on w.incident_type = m.incident_type
)

select
    a.detector,
    a.cell_key,
    a.alert_start,
    a.alert_end_exclusive,
    a.alert_ts
from cell_alerts as a
where not exists (
    select 1
    from mapped_windows as w
    where w.detector = a.detector
      and w.cell_key = a.cell_key
      and a.alert_start < w.window_end_exclusive
      and a.alert_end_exclusive > w.window_start
)
