{{ config(
    severity='warn',
    store_failures=true,
    tags=['ops', 'dlq', 'monitoring']
) }}

{#
    Operational warning test: alerts (without blocking the DAG) when malformed
    records land in iceberg.ops.quarantine_dlq within the inspected date window.
    Offending rows are stored in iceberg.dq_failures for easy Superset/SQL inspection.
#}
select
    pipeline_string,
    raw_payload,
    _error_reason,
    _quarantine_timestamp
from {{ source('ops', 'quarantine_dlq') }}
where {{ date_window_filter('_quarantine_timestamp') }}
