select
    cell_key,
    ts_hour,
    erab_abnormal_releases,
    erab_releases_total
from {{ ref('stg_counters') }}
where erab_abnormal_releases > erab_releases_total
