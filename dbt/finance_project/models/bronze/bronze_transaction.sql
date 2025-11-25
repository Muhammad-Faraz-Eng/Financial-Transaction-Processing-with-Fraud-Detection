{{
    config(
        materialized='incremental',
        schema='bronze',
        alias='transaction'
    )
}}

with filtering as (
    select
        {{flatten('data', 'amount')}}::numeric as amount,
        {{flatten('data', 'status')}} as status,
        {{flatten('data', 'currency')}} as currency,
        {{flatten('data', 'account_id')}} as account_id,
        {{flatten('data', 'merchant_id')}} as merchant_id,
        {{flatten('data', 'geo_latitude')}}::numeric as geo_latitude,
        {{flatten('data', 'bad_data_flag')}}::boolean as bad_data_flag,
        {{flatten('data', 'geo_longitude')}}::numeric as geo_longitude,
        {{flatten('data', 'transaction_id')}} as transaction_id,
        {{flatten('data', 'event_timestamp')}}::timestamptz as event_timestamp,
        event_id as raw_event_id,
        ingestion_time ::timestamptz as ingestion_time
    from {{ source('raw', 'events') }}
    where event_type = 'transaction'
    {% if is_incremental() %}
        and ingestion_time  > (
            select coalesce(max(inserted_at::timestamptz), '1970-01-01'::timestamptz)
            from {{this}}
        )
    {% endif %}
)

select  
    transaction_id,
    account_id,
    merchant_id,
    amount,
    currency,
    status,
    event_timestamp,
    geo_latitude,
    geo_longitude,
    bad_data_flag,
    raw_event_id,
    ingestion_time as inserted_at
from 
    filtering