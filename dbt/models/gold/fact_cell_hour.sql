/*
    fact_cell_hour — Incremental fact table with KPI computation.

    Strategy: delete+insert on (cell_key, ts_hour).
    Watermark: process rows where ingested_at > max(ingested_at) already
    in the fact.  This catches late-arriving files and corrected duplicates
    regardless of their ts_hour.  A lookback window on ts_hour would miss
    old-dated corrections that arrive after the window closes.

    KPI formulas (SUM first, then divide — null-safe):
      erab_setup_sr    = success / NULLIF(attempts, 0)
      erab_drop_rate   = abnormal / NULLIF(releases_total, 0)
      prb_util_dl      = prb_dl_used / NULLIF(prb_dl_available, 0)
      avg_dl_mbps      = dl_volume_mb * 8 / 3600
      degraded_hour    = drop_rate > threshold AND volume >= min_volume

    Trade-off: computing degraded_hour here (instead of in marts) means
    changing the threshold requires a --full-refresh, but it pre-computes
    the flag for every downstream consumer so mart queries stay fast.
*/

{{
    config(
        materialized = 'incremental',
        unique_key   = ['cell_key', 'ts_hour'],
        incremental_strategy = 'delete+insert'
    )
}}

with thresholds as (
    select
        drop_rate_threshold::numeric as drop_rate_threshold,
        min_volume::numeric          as min_volume
    from {{ ref('kpi_thresholds') }}
    limit 1
),

counters as (
    select *
    from {{ ref('stg_counters') }}
    {% if is_incremental() %}
    where ingested_at > (select max(ingested_at) from {{ this }})
    {% endif %}
),

with_kpis as (
    select
        s.cell_key,
        s.ts_hour,
        s.erab_setup_attempts,
        s.erab_setup_success,
        s.erab_releases_total,
        s.erab_abnormal_releases,
        s.dl_volume_mb,
        s.ul_volume_mb,
        s.prb_dl_used,
        s.prb_dl_available,
        s.active_users_avg,
        -- KPIs
        s.erab_setup_success::numeric
            / nullif(s.erab_setup_attempts, 0)          as erab_setup_sr,
        s.erab_abnormal_releases::numeric
            / nullif(s.erab_releases_total, 0)          as erab_drop_rate,
        s.prb_dl_used::numeric
            / nullif(s.prb_dl_available, 0)             as prb_util_dl,
        s.dl_volume_mb * 8.0 / 3600.0                   as avg_dl_mbps,
        -- degraded_hour flag
        case
            when s.erab_abnormal_releases::numeric
                 / nullif(s.erab_releases_total, 0) > t.drop_rate_threshold
                 and s.erab_releases_total >= t.min_volume
            then true
            else false
        end                                              as degraded_hour,
        s.ingested_at
    from counters as s
    cross join thresholds as t
),

-- Point-in-time join to dim_cell: ts_hour within [valid_from, valid_to)
joined as (
    select
        d.cell_sk,
        f.cell_key,
        f.ts_hour,
        f.erab_setup_attempts,
        f.erab_setup_success,
        f.erab_releases_total,
        f.erab_abnormal_releases,
        f.dl_volume_mb,
        f.ul_volume_mb,
        f.prb_dl_used,
        f.prb_dl_available,
        f.active_users_avg,
        f.erab_setup_sr,
        f.erab_drop_rate,
        f.prb_util_dl,
        f.avg_dl_mbps,
        f.degraded_hour,
        f.ingested_at
    from with_kpis as f
    left join {{ ref('dim_cell') }} as d
        on  f.cell_key = d.cell_key
        and f.ts_hour >= d.valid_from::timestamp
        and (d.valid_to is null or f.ts_hour < d.valid_to::timestamp)
)

select * from joined
