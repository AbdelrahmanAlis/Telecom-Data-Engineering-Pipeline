/*
    mart_config_change_impact (Q5) — Before/after comparison for every
    non-first version in dim_cell over change_window_days.
*/
with params as (
    select
        max(case when param = 'change_window_days'      then value::integer end) as window_days,
        max(case when param = 'change_min_rel_increase' then value::numeric end) as min_rel_inc,
        max(case when param = 'change_min_z'            then value::numeric end) as min_z
    from {{ ref('detection_params') }}
),

versioned as (
    select
        cell_sk,
        cell_key,
        vendor,
        software_version,
        bandwidth_mhz,
        valid_from,
        lag(software_version) over (partition by cell_key order by valid_from) as prev_software_version,
        lag(valid_from)       over (partition by cell_key order by valid_from) as prev_valid_from
    from {{ ref('dim_cell') }}
),

changes as (
    select *
    from versioned
    where prev_valid_from is not null
),

window_stats as (
    select
        c.cell_sk,
        c.cell_key,
        c.prev_software_version,
        c.software_version,
        c.valid_from                                                            as change_date,
        sum(case when f.ts_hour <  c.valid_from::timestamp then f.erab_releases_total    else 0 end)::bigint as before_releases,
        sum(case when f.ts_hour <  c.valid_from::timestamp then f.erab_abnormal_releases else 0 end)::bigint as before_abnormal,
        sum(case when f.ts_hour >= c.valid_from::timestamp then f.erab_releases_total    else 0 end)::bigint as after_releases,
        sum(case when f.ts_hour >= c.valid_from::timestamp then f.erab_abnormal_releases else 0 end)::bigint as after_abnormal
    from changes as c
    cross join params as p
    inner join {{ ref('fact_cell_hour') }} as f
        on  f.cell_key = c.cell_key
        and f.ts_hour >= (c.valid_from::timestamp - (p.window_days || ' days')::interval)
        and f.ts_hour <  (c.valid_from::timestamp + (p.window_days || ' days')::interval)
    group by
        c.cell_sk, c.cell_key, c.prev_software_version, c.software_version, c.valid_from
),

metrics as (
    select
        ws.*,
        ws.before_abnormal::numeric / nullif(ws.before_releases, 0) as before_drop_rate,
        ws.after_abnormal::numeric  / nullif(ws.after_releases, 0)  as after_drop_rate,
        (ws.before_abnormal + ws.after_abnormal)::numeric
            / nullif(ws.before_releases + ws.after_releases, 0)     as p_pool
    from window_stats as ws
),

scored as (
    select
        m.*,
        (m.after_drop_rate - m.before_drop_rate)                                    as abs_change,
        (m.after_drop_rate - m.before_drop_rate) / nullif(m.before_drop_rate, 0)    as rel_change,
        (m.after_drop_rate - m.before_drop_rate) / nullif(
            sqrt(
                m.p_pool * (1.0 - m.p_pool)
                * (1.0 / nullif(m.before_releases::numeric, 0) + 1.0 / nullif(m.after_releases::numeric, 0))
            ),
            0
        )                                                                           as z_score
    from metrics as m
)

select
    s.cell_sk,
    s.cell_key,
    s.prev_software_version,
    s.software_version,
    s.change_date,
    s.before_releases,
    s.before_abnormal,
    s.before_drop_rate,
    s.after_releases,
    s.after_abnormal,
    s.after_drop_rate,
    s.abs_change,
    s.rel_change,
    s.z_score,
    case
        when s.rel_change >=  p.min_rel_inc and s.z_score >=  p.min_z then 'degraded'
        when s.rel_change <= -p.min_rel_inc and s.z_score <= -p.min_z then 'improved'
        else 'neutral'
    end                                                                             as verdict,
    (s.change_date::timestamp + (p.window_days || ' days')::interval)::timestamp     as alert_ts
from scored as s
cross join params as p
