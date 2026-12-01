select
    cell_key,
    created_at,
    updated_at
from {{ ref('stg_cells') }}
where updated_at < created_at
