select
    cell_key,
    ts_hour
from {{ ref('stg_counters') }}
where erab_setup_attempts    < 0
   or erab_setup_success     < 0
   or erab_releases_total    < 0
   or erab_abnormal_releases < 0
   or dl_volume_mb           < 0
   or ul_volume_mb           < 0
   or prb_dl_used            < 0
   or prb_dl_available       < 0
   or active_users_avg       < 0
