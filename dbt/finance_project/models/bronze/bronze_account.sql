{{
    config(materialized='incremental',
        schema='bronze',
        alias='account'
    )
}}

with filtering as (
    select
        {{flatten('data','account_id')}} as account_id ,
        {{flatten('data','customer_id')}} as  customer_id,
        {{flatten('data','card_type')}} as card_type ,
        {{flatten('data','card_limit')}}::numeric as card_limit ,
        {{flatten('data','expiry_date')}}::timestamptz as  expiry_date ,
        {{flatten('data','bad_data_flag')}}::boolean as bad_data_flag ,
        event_id as raw_event_id,
        ingestion_time ::timestamptz as ingestion_time
    from
        {{
            source('raw','events')
        }}
    where
        event_type = 'account'
    {% if is_incremental() %}
        and ingestion_time  > (
            select coalesce(max(inserted_at::timestamptz), '1970-01-01'::timestamptz)
            from {{this}}
        )
    {% endif %}
)

select 
   account_id  ,
    customer_id ,                       -- links to customer
    card_type ,
    card_limit,
    expiry_date,
    bad_data_flag,
    raw_event_id,
    ingestion_time  as inserted_at 
from 
    filtering