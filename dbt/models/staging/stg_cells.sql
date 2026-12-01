with lte_cells as (
    select
        mcc || '-' || net || '-' || area || '-' || cell as cell_key,
        mcc::integer                                    as mcc,
        net::integer                                    as operator_code,
        area::integer                                   as area_code,
        cell::bigint                                    as cell_id,
        lon::numeric                                    as lon,
        lat::numeric                                    as lat,
        samples::integer                                as samples,
        case
            when samples::integer = 1              then 'low'
            when samples::integer between 2 and 4  then 'medium'
            else 'high'
        end                                             as location_confidence,
        to_timestamp(created::bigint)::timestamp        as created_at,
        to_timestamp(updated::bigint)::timestamp        as updated_at
    from {{ source('bronze', 'opencellid_raw') }}
    where radio = 'LTE'
)

select
    c.cell_key,
    c.mcc,
    c.operator_code,
    c.area_code,
    c.cell_id,
    c.lon,
    c.lat,
    c.samples,
    c.location_confidence,
    coalesce(rb.region, 'other') as region,
    c.created_at,
    c.updated_at
from lte_cells as c
left join {{ ref('region_boxes') }} as rb
    on  c.lat between rb.lat_min and rb.lat_max
    and c.lon between rb.lon_min and rb.lon_max
