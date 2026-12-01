select
    cell_key,
    ts_hour,
    prb_dl_used,
    prb_dl_available
from {{ ref('stg_counters') }}
where prb_dl_used > prb_dl_available
