/*
    Threshold calibration query (outside the models; never uses ground_truth).
    Rule: drop_rate_threshold = P99.5 over eligible clean hours
    (erab_releases_total >= min_volume) rounded UP to the next 0.5%.
*/
select
    count(*) as eligible_hours,
    round(percentile_cont(0.50)  within group (order by erab_drop_rate)::numeric, 6) as p50,
    round(percentile_cont(0.90)  within group (order by erab_drop_rate)::numeric, 6) as p90,
    round(percentile_cont(0.95)  within group (order by erab_drop_rate)::numeric, 6) as p95,
    round(percentile_cont(0.99)  within group (order by erab_drop_rate)::numeric, 6) as p99,
    round(percentile_cont(0.995) within group (order by erab_drop_rate)::numeric, 6) as p995,
    round(percentile_cont(0.999) within group (order by erab_drop_rate)::numeric, 6) as p999,
    round(max(erab_drop_rate)::numeric, 6) as max_drop_rate,
    ceil(percentile_cont(0.995) within group (order by erab_drop_rate) * 200.0) / 200.0 as calibrated_threshold
from {{ ref('fact_cell_hour') }}
where erab_releases_total >= (select min_volume from {{ ref('kpi_thresholds') }} limit 1)
