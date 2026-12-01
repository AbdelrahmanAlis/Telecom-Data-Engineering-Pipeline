/*
    stg_counters — Cleaned, deduplicated hourly LTE performance counters.

    Materialized as INCREMENTAL (delete+insert) on (cell_key, ts_hour).
    Lookback: on each incremental run, reprocesses bronze rows ingested
    within the last var("stg_counters_lookback") interval (default 3 days)
    to catch late-arriving or corrected files.  The dedup logic keeps the
    row with the latest ingested_at per grain.

    Full initial load runs when the target table does not yet exist or
    when invoked with --full-refresh.
*/

{{
    config(
        materialized         = 'incremental',
        unique_key           = ['cell_key', 'ts_hour'],
        incremental_strategy = 'delete+insert',
        on_schema_change     = 'sync_all_columns'
    )
}}

with ranked as (
    select
        cell_key::text                      as cell_key,
        ts_hour::timestamp                  as ts_hour,
        erab_setup_attempts::integer        as erab_setup_attempts,
        erab_setup_success::integer         as erab_setup_success,
        erab_releases_total::integer        as erab_releases_total,
        erab_abnormal_releases::integer     as erab_abnormal_releases,
        dl_volume_mb::numeric               as dl_volume_mb,
        ul_volume_mb::numeric               as ul_volume_mb,
        prb_dl_used::integer                as prb_dl_used,
        prb_dl_available::integer           as prb_dl_available,
        active_users_avg::numeric           as active_users_avg,
        source_file::text                   as source_file,
        ingested_at::timestamptz            as ingested_at,
        row_number() over (
            partition by cell_key, ts_hour
            order by ingested_at desc
        ) as rn
    from {{ source('bronze', 'counters_raw') }}
    {% if is_incremental() %}
    where ingested_at > (
        select max(ingested_at)
            - interval '{{ var("stg_counters_lookback", "3 days") }}'
        from {{ this }}
    )
    {% endif %}
)

select
    cell_key,
    ts_hour,
    erab_setup_attempts,
    erab_setup_success,
    erab_releases_total,
    erab_abnormal_releases,
    dl_volume_mb,
    ul_volume_mb,
    prb_dl_used,
    prb_dl_available,
    active_users_avg,
    source_file,
    ingested_at
from ranked
where rn = 1
