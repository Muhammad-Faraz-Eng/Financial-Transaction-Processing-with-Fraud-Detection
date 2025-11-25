{{
    config(materialized='incremental',
        schema='bronze',
        alias='merchant'
    )
}}

with filtering as (
    select
    {{flatten('data', 'category')}} as category,
    {{flatten('data', 'nation_id')}} as nation_id,
    {{flatten('data', 'merchant_name')}} as merchant_name,
    {{flatten('data', 'merchant_id')}} as merchant_id,
    {{flatten('data', 'bad_data_flag')}}::boolean as bad_data_flag,
    event_id as raw_event_id,
    ingestion_time ::timestamptz as ingestion_time
    from 
    {{
        source('raw' , 'events')
    }}
    where
        event_type = 'merchant'
    {% if is_incremental() %}
        and ingestion_time  > (
            select coalesce(max(inserted_at::timestamptz), '1970-01-01'::timestamptz)
            from {{this}}
        )
    {% endif %}
)

select  
    merchant_id,
    merchant_name,
    category,
    nation_id,
    bad_data_flag,
    raw_event_id,
    ingestion_time as inserted_at
from 
    filtering