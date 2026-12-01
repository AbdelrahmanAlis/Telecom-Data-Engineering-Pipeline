select
    cell_key,
    lat,
    lon
from {{ ref('stg_cells') }}
where lat < 22.0 or lat > 31.7
   or lon < 24.5 or lon > 36.0
