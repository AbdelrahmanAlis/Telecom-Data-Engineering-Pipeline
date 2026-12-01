/*
    Singular test: exactly one is_current = true per cell_key in dim_cell.
    Returns rows that violate this rule (count != 1).
*/
select
    cell_key,
    count(*) as current_versions
from {{ ref('dim_cell') }}
where is_current = true
group by cell_key
having count(*) != 1
