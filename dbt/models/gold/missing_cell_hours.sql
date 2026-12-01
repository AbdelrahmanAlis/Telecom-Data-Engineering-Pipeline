/*
    missing_cell_hours — View: expected hours with no matching fact row.

    Anti-join of expected_cell_hours against fact_cell_hour.
    Every row here represents a cell-hour where we expected data but
    received none — i.e. the cell was silent or the file was missing.
*/

{{
    config(
        materialized = 'view'
    )
}}

select
    e.cell_key,
    e.ts_hour
from {{ ref('expected_cell_hours') }} as e
left join {{ ref('fact_cell_hour') }} as f
    on  e.cell_key = f.cell_key
    and e.ts_hour  = f.ts_hour
where f.cell_key is null
