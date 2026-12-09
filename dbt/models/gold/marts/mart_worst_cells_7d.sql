/*
    mart_worst_cells_7d (Q1) — View: per region, worst cells by drop rate
    over the last 7 days of data with enough volume, plus change vs prev 7 days.
*/
{{
    config(
        materialized = 'view'
    )
}}

with bounds as (
    select
        max(day_date) as max_day,
        (select min_volume::numeric from {{ ref('kpi_thresholds') }} limit 1) as min_vol
    from {{ ref('mart_cell_day_kpis') }}
),

curr_7d as (
    select
        k.region,
        k.cell_key,
        sum(k.erab_releases_total)::bigint    as releases_7d,
        sum(k.erab_abnormal_releases)::bigint as abnormal_7d,
        sum(k.erab_abnormal_releases)::numeric
            / nullif(sum(k.erab_releases_total), 0) as drop_rate_7d,
        sum(k.degraded_hours)::integer        as degraded_hours_7d
    from {{ ref('mart_cell_day_kpis') }} as k
    cross join bounds as b
    where k.day_date between (b.max_day - 6) and b.max_day
    group by k.region, k.cell_key, b.min_vol
    having sum(k.erab_releases_total) >= b.min_vol
),

prev_7d as (
    select
        k.cell_key,
        sum(k.erab_abnormal_releases)::numeric
            / nullif(sum(k.erab_releases_total), 0) as prev_drop_rate_7d
    from {{ ref('mart_cell_day_kpis') }} as k
    cross join bounds as b
    where k.day_date between (b.max_day - 13) and (b.max_day - 7)
    group by k.cell_key, b.min_vol
    having sum(k.erab_releases_total) >= b.min_vol
),

worst_Cells_in_region as(
    select
        c.region,
        c.cell_key,
        row_number() over (
            partition by c.region
            order by c.drop_rate_7d desc, c.cell_key
        )::integer                                  as rank_in_region,
        c.releases_7d,
        c.abnormal_7d,
        c.drop_rate_7d,
        p.prev_drop_rate_7d,
        (c.drop_rate_7d - p.prev_drop_rate_7d)      as drop_rate_change,
        c.degraded_hours_7d
    from curr_7d as c
    left join prev_7d as p
        on c.cell_key = p.cell_key
)

select * 
from worst_cells_in_region
where rank_in_region <= 10

