{#
    Shared gaps-and-islands macro for hourly time series.

    Assigns `island_id` by subtracting ROW_NUMBER() over (partition_cols, ts_col)
    from integer epoch hours.  Consecutive hours share the same `island_id`
    (including across midnight); any gap increments epoch hours faster than
    row_number and starts a new island.
#}
{% macro assign_hour_islands(cte_name, ts_col='ts_hour', partition_cols=['cell_key']) -%}
select
    *,
    (extract(epoch from {{ ts_col }})::bigint / 3600)::bigint
    - row_number() over (
        partition by {{ partition_cols | join(', ') }}
        order by {{ ts_col }}
    ) as island_id
from {{ cte_name }}
{%- endmacro %}
