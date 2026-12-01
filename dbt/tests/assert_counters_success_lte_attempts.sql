select
    cell_key,
    ts_hour,
    erab_setup_success,
    erab_setup_attempts
from {{ ref('stg_counters') }}
where erab_setup_success > erab_setup_attempts
