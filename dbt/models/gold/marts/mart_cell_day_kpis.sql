/*
    mart_cell_day_kpis — Daily cell KPI summary.
    Grain: (cell_key, day_date).
    KPI rule: always SUM counters first, then divide.
*/
select
    f.cell_key,
    f.ts_hour::date                                             as day_date,
    max(d.region)                                               as region,
    max(d.vendor)                                               as vendor,
    max(d.bandwidth_mhz)                                        as bandwidth_mhz,
    count(*)::integer                                           as hours_observed,
    sum(case when f.degraded_hour then 1 else 0 end)::integer   as degraded_hours,
    sum(f.erab_setup_attempts)::bigint                          as erab_setup_attempts,
    sum(f.erab_setup_success)::bigint                           as erab_setup_success,
    sum(f.erab_releases_total)::bigint                          as erab_releases_total,
    sum(f.erab_abnormal_releases)::bigint                       as erab_abnormal_releases,
    sum(f.dl_volume_mb)                                         as dl_volume_mb,
    sum(f.ul_volume_mb)                                         as ul_volume_mb,
    sum(f.prb_dl_used)::bigint                                  as prb_dl_used,
    sum(f.prb_dl_available)::bigint                             as prb_dl_available,
    avg(f.active_users_avg)                                     as active_users_avg,
    max(f.prb_util_dl)                                          as busy_hour_prb_util,
    -- KPIs computed from sums
    sum(f.erab_setup_success)::numeric
        / nullif(sum(f.erab_setup_attempts), 0)                 as erab_setup_sr,
    sum(f.erab_abnormal_releases)::numeric
        / nullif(sum(f.erab_releases_total), 0)                 as erab_drop_rate,
    sum(f.prb_dl_used)::numeric
        / nullif(sum(f.prb_dl_available), 0)                    as prb_util_dl,
    sum(f.dl_volume_mb) * 8.0 / nullif(count(*) * 3600.0, 0)    as avg_dl_mbps
from {{ ref('fact_cell_hour') }} as f
left join {{ ref('dim_cell') }} as d
    on f.cell_sk = d.cell_sk
group by f.cell_key, f.ts_hour::date
