with parsed as (
    select
        cell_key::text                                                  as cell_key,
        substring(source_file from '(\d{4}-\d{2}-\d{2})')::date         as snapshot_date,
        region::text                                                    as region,
        vendor::text                                                    as vendor,
        software_version::text                                          as software_version,
        bandwidth_mhz::integer                                          as bandwidth_mhz,
        source_file::text                                               as source_file,
        ingested_at::timestamptz                                        as ingested_at
    from {{ source('bronze', 'cell_inventory_raw') }}
),

ranked as (
    select
        *,
        row_number() over (
            partition by cell_key, snapshot_date
            order by ingested_at desc
        ) as rn
    from parsed
)

select
    cell_key,
    snapshot_date,
    region,
    vendor,
    software_version,
    bandwidth_mhz,
    source_file,
    ingested_at
from ranked
where rn = 1
