/*
    Singular test: validity periods in dim_cell are contiguous and
    non-overlapping for each cell_key.

    For each cell_key with more than one version, verify:
    1. The valid_to of version N equals the valid_from of version N+1
       (contiguous — no gaps).
    2. No two periods overlap (guaranteed by contiguity if valid_to is
       exclusive, but checked explicitly).

    Returns rows where the gap between consecutive versions is not zero.
*/
with ordered as (
    select
        cell_key,
        valid_from,
        valid_to,
        lead(valid_from) over (
            partition by cell_key order by valid_from
        ) as next_valid_from
    from {{ ref('dim_cell') }}
)

-- Only check rows that are NOT the last version (valid_to is not null)
select
    cell_key,
    valid_from,
    valid_to,
    next_valid_from
from ordered
where valid_to is not null
  and valid_to != next_valid_from
