/*
    dim_cell — SCD Type 2 dimension for monitored cells.

    Design decisions:
    - Built as a plain dbt SQL model (not a dbt snapshot) because we are
      back-filling history from daily inventory snapshots, not capturing
      live CDC events.
    - Tracked attributes: vendor, software_version, bandwidth_mhz, region.
      A new version row is created whenever any of these changes between
      consecutive snapshot_dates.
    - Static attributes from stg_cells (OpenCelliD): operator_code, lat, lon,
      location_confidence.  These are joined once (they don't change daily).
    - valid_from / valid_to convention: valid_to is EXCLUSIVE — it equals the
      next version's valid_from.  The current row has valid_to = NULL,
      meaning "still valid".  is_current = true for the latest version.
    - Surrogate key cell_sk = md5(cell_key || valid_from).
*/

with inventory_changes as (
    -- Detect when any tracked attribute changes compared to the previous day
    select
        cell_key,
        snapshot_date,
        region,
        vendor,
        software_version,
        bandwidth_mhz,
        lag(region)           over w as prev_region,
        lag(vendor)           over w as prev_vendor,
        lag(software_version) over w as prev_software_version,
        lag(bandwidth_mhz)    over w as prev_bandwidth_mhz
    from {{ ref('stg_cell_inventory') }}
    window w as (partition by cell_key order by snapshot_date)
),

change_flags as (
    -- Mark rows where a change occurred (or the very first row)
    select
        *,
        case
            when prev_region is null                           then true  -- first row
            when region           is distinct from prev_region           then true
            when vendor           is distinct from prev_vendor           then true
            when software_version is distinct from prev_software_version then true
            when bandwidth_mhz    is distinct from prev_bandwidth_mhz    then true
            else false
        end as is_change
    from inventory_changes
),

version_starts as (
    -- Keep only change rows — each one starts a new SCD2 version
    select
        cell_key,
        snapshot_date as valid_from,
        region,
        vendor,
        software_version,
        bandwidth_mhz
    from change_flags
    where is_change
),

with_valid_to as (
    select
        cell_key,
        valid_from,
        region,
        vendor,
        software_version,
        bandwidth_mhz,
        lead(valid_from) over (
            partition by cell_key order by valid_from
        ) as valid_to   -- exclusive; NULL for current version
    from version_starts
),

final as (
    select
        {{ dbt_utils.generate_surrogate_key(['d.cell_key', 'd.valid_from']) }} as cell_sk,
        d.cell_key,
        d.vendor,
        d.software_version,
        d.bandwidth_mhz,
        d.region,
        -- Static attributes from OpenCelliD reference
        c.operator_code,
        c.lat,
        c.lon,
        c.location_confidence,
        d.valid_from,
        d.valid_to,
        (d.valid_to is null) as is_current
    from with_valid_to as d
    left join {{ ref('stg_cells') }} as c
        on d.cell_key = c.cell_key
)

select * from final
