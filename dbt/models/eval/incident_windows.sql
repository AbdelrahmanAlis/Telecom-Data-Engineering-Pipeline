/*
    incident_windows — Normalized ground_truth windows.

    window_start = start_ts::timestamp.
    window_end_exclusive = end_ts::timestamp, EXCEPT for 'silent_cell' where
    end_ts is the LAST silent hour (inclusive), so we add 1 hour to make it
    exclusive like all other incident types.
*/
select
    incident_id,
    cell_key,
    type                                                        as incident_type,
    start_ts::timestamp                                         as window_start,
    case
        when type = 'silent_cell' then end_ts::timestamp + interval '1 hour'
        else end_ts::timestamp
    end                                                         as window_end_exclusive,
    description
from {{ ref('ground_truth') }}
