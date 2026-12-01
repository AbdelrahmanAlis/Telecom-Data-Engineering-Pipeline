/*
    expected_cell_hours — The full Cartesian set of monitored cells × hours.

    For each monitored cell, generate every hour from the cell's first
    inventory date through the last hour in the data period.
    This is the "universe" of cell-hours we expect to have data for.
    Anti-joining this with fact_cell_hour reveals missing / silent hours.
*/

with cell_first_date as (
    select
        cell_key,
        min(snapshot_date) as first_date
    from {{ ref('stg_cell_inventory') }}
    group by cell_key
),

data_period as (
    -- Use the later of max counter hour or max inventory date (+23h) so that
    -- days where ALL counter files failed ingestion (e.g. D6) still appear in missing_cell_hours.
    select greatest(
        coalesce((select max(ts_hour) from {{ ref('stg_counters') }}), '1970-01-01'::timestamp),
        (select max(snapshot_date)::timestamp + interval '23 hours' from {{ ref('stg_cell_inventory') }})
    ) as last_hour
),

cell_hours as (
    select
        c.cell_key,
        gs.hour as ts_hour
    from cell_first_date as c
    cross join data_period as dp
    cross join lateral generate_series(
        c.first_date::timestamp,
        dp.last_hour,
        interval '1 hour'
    ) as gs(hour)
)

select
    cell_key,
    ts_hour
from cell_hours
