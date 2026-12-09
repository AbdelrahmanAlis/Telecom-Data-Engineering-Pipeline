/*
    eval_incident_detection — One row per (incident_id, detector) pair.
    Does NOT merge detectors into one boolean; each mapped pair (e.g.
    I4 x degraded_periods and I4 x config_change_impact) is evaluated separately.
*/
with all_alerts as (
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

mapped as (
    select
        w.incident_id,
        w.cell_key,
        w.incident_type,
        m.detector,
        w.window_start,
        w.window_end_exclusive,
        a.alert_ts
    from {{ ref('incident_windows') }} as w
    inner join {{ ref('incident_detector_map') }} as m
        on w.incident_type = m.incident_type
    left join all_alerts as a
        on  a.detector = m.detector
        and a.cell_key = w.cell_key
        and a.alert_start < w.window_end_exclusive
        and a.alert_end_exclusive > w.window_start
)

select
    incident_id,
    detector,
    cell_key,
    incident_type,
    window_start,
    window_end_exclusive,
    bool_or(alert_ts is not null)                                                       as detected,
    min(alert_ts)                                                                       as first_alert_ts,
    round((extract(epoch from (min(alert_ts) - window_start)) / 3600.0)::numeric, 2)    as detection_delay_hours,
    round((extract(epoch from (min(alert_ts) - window_start)) / 86400.0)::numeric, 2)   as detection_delay_days
from mapped
group by
    incident_id, detector, cell_key, incident_type, window_start, window_end_exclusive
order by incident_id, detector
