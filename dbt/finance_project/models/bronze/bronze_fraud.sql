{{
    config(materialized='incremental',
        schema='bronze',
        alias='fraud'
    )
}}


with filtering as (
    select 
        {{flatten('data', 'fraud_id')}} as fraud_id,
        {{flatten('data', 'risk_level')}} as risk_level,
        {{flatten('data', 'fraud_score')}}::numeric as fraud_score,
        {{flatten('data', 'transaction_id')}} as transaction_id,
        {{flatten('data', 'bad_data_flag')}}::boolean as bad_data_flag,
        event_id as raw_event_id,
        ingestion_time  ::timestamptz as ingestion_time
    from 
        {{
            source('raw' , 'events')
        }}
    where 
        event_type = 'fraud'
    {% if is_incremental() %}
        and ingestion_time  > (
            select coalesce(max(inserted_at::timestamptz), '1970-01-01'::timestamptz) 
            from {{ this }})
    {% endif %}
)

select 
    fraud_id,
    transaction_id,
    fraud_score,
    risk_level,
    bad_data_flag,
    raw_event_id,
    ingestion_time as inserted_at  
from filtering