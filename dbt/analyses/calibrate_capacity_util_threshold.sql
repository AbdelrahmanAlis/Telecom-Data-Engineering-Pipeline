/*
    Capacity utilization threshold calibration query (clean scenario, no ground_truth).
    Evaluates the distribution of weekly mean busy-hour PRB utilization over
    full 7-day weeks.
*/
with full_weeks as (
    select
        cell_key,
        date_trunc('week', day_date)::date as week_start,
        avg(busy_hour_prb_util)            as weekly_busy_hour_util
    from {{ ref('mart_cell_day_kpis') }}
    group by cell_key, date_trunc('week', day_date)::date
    having count(*) = 7
)
select
    count(*) as total_cell_weeks,
    round(percentile_cont(0.50)  within group (order by weekly_busy_hour_util)::numeric, 4) as p50,
    round(percentile_cont(0.90)  within group (order by weekly_busy_hour_util)::numeric, 4) as p90,
    round(percentile_cont(0.95)  within group (order by weekly_busy_hour_util)::numeric, 4) as p95,
    round(percentile_cont(0.99)  within group (order by weekly_busy_hour_util)::numeric, 4) as p99,
    round(percentile_cont(0.995) within group (order by weekly_busy_hour_util)::numeric, 4) as p995,
    round(percentile_cont(0.999) within group (order by weekly_busy_hour_util)::numeric, 4) as p999,
    round(max(weekly_busy_hour_util)::numeric, 4) as max_util
from full_weeks
