/*
    eval_summary — Per-detector recall, precision, and false alarms per 1,000 cell-days.
    network_wide silent_periods alerts are reported separately.
*/
with detectors as (
    select distinct detector
    from {{ ref('incident_detector_map') }}
),

cell_days as (
    select count(*)::numeric as total_cell_days
    from {{ ref('mart_cell_day_kpis') }}
),

all_cell_alerts as (
    select 'degraded_periods' as detector, cell_key, period_start as alert_start, period_end + interval '1 hour' as alert_end_exclusive
    from {{ ref('mart_degraded_periods') }}
    union all
    select 'silent_periods' as detector, cell_key, period_start as alert_start, period_end + interval '1 hour' as alert_end_exclusive
    from {{ ref('mart_silent_periods') }}
    where scope = 'cell'
    union all
    select 'capacity_risk' as detector, cell_key, week_start::timestamp as alert_start, (week_start + interval '7 days')::timestamp as alert_end_exclusive
    from {{ ref('mart_capacity_risk') }}
    union all
    select 'config_change_impact' as detector, cell_key, change_date::timestamp as alert_start, (change_date::timestamp + interval '1 day') as alert_end_exclusive
    from {{ ref('mart_config_change_impact') }}
    where verdict = 'degraded'
),

network_wide as (
    select count(*)::integer as network_wide_alerts
    from {{ ref('mart_silent_periods') }}
    where scope = 'network_wide'
),

incident_hits as (
    select
        m.detector,
        w.incident_id,
        max(case when a.cell_key is not null then 1 else 0 end) as is_detected
    from {{ ref('incident_windows') }} as w
    inner join {{ ref('incident_detector_map') }} as m
        on w.incident_type = m.incident_type
    left join all_cell_alerts as a
        on  a.detector = m.detector
        and a.cell_key = w.cell_key
        and a.alert_start < w.window_end_exclusive
        and a.alert_end_exclusive > w.window_start
    group by m.detector, w.incident_id
),

incident_stats as (
    select
        detector,
        count(*)::integer         as incidents,
        sum(is_detected)::integer as detected
    from incident_hits
    group by detector
),

alert_stats as (
    select
        detector,
        count(*)::integer as total_cell_alerts
    from all_cell_alerts
    group by detector
),

fa_stats as (
    select
        detector,
        count(*)::integer as false_alarms
    from {{ ref('eval_false_alarms') }}
    group by detector
)

select
    d.detector,
    coalesce(i.incidents, 0)                                            as incidents,
    coalesce(i.detected, 0)                                             as detected,
    round((coalesce(i.detected, 0)::numeric / nullif(i.incidents, 0)), 4) as recall,
    coalesce(a.total_cell_alerts, 0)                                    as total_cell_alerts,
    coalesce(f.false_alarms, 0)                                         as false_alarms,
    round(
        ((coalesce(a.total_cell_alerts, 0) - coalesce(f.false_alarms, 0))::numeric
        / nullif(a.total_cell_alerts, 0)),
        4
    )                                                                   as precision,
    round(
        (coalesce(f.false_alarms, 0)::numeric * 1000.0 / nullif(cd.total_cell_days, 0)),
        4
    )                                                                   as false_alarms_per_1000_cell_days,
    case
        when d.detector = 'silent_periods' then nw.network_wide_alerts
        else 0
    end                                                                 as network_wide_alerts
from detectors as d
left join incident_stats as i on d.detector = i.detector
left join alert_stats    as a on d.detector = a.detector
left join fa_stats       as f on d.detector = f.detector
cross join cell_days     as cd
cross join network_wide  as nw
order by d.detector
