{{
    config(materialized='incremental',
        schema='bronze',
        alias='dispute'
    )
}}

with filtering as (
    select
    {{flatten('data', 'reason')}} as reason,
    {{flatten('data', 'status')}} as status,
    {{flatten('data', 'dispute_id')}} as dispute_id,
    {{flatten('data', 'transaction_id')}} as transaction_id,
    {{flatten('data', 'bad_data_flag')}}::boolean as bad_data_flag,
    {{flatten('data', 'resolution_date')}}::timestamptz as resolution_date,
    event_id as raw_event_id,
    ingestion_time ::timestamptz as ingestion_time
    from 
    {{
        source('raw' , 'events')
    }}
    where
        event_type = 'dispute'
    {% if is_incremental() %}
        and ingestion_time  > (
            select coalesce(max(inserted_at::timestamptz), '1970-01-01'::timestamptz)
            from {{this}}
        )
    {% endif %}
)

select  
    dispute_id,
    transaction_id,
    reason,
    status,
    resolution_date,
    bad_data_flag,
    raw_event_id,
    ingestion_time as inserted_at
from 
    filtering

    