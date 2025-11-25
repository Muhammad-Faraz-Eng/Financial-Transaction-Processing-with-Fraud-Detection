{{
    config(materialized='incremental',
        schema='bronze',
        alias='card'
    )
}}

with filtering as (
    select  
        {{flatten('data', 'card_id')}} as card_id,
        {{flatten('data', 'card_type')}} as card_type,
        {{flatten('data', 'account_id')}} as account_id,
        {{flatten('data', 'expiry_date')}}::timestamptz as expiry_date,
        {{flatten('data', 'credit_limit')}}::numeric as credit_limit,
        {{flatten('data', 'bad_data_flag')}}::boolean as bad_data_flag,
        event_id as raw_event_id,
        ingestion_time ::timestamptz as ingestion_time
    from    
        {{
            source('raw','events')
        }}
    where
        event_type = 'card'      
        {% if is_incremental %}
        and ingestion_time  > (
            select coalesce(max(inserted_at::timestamptz), '1970-01-01'::timestamptz)
            from {{this}}
        )  
        {% endif %}
)

select 
    card_id,
    account_id,
    card_type,
    credit_limit,
    expiry_date,
    bad_data_flag,
    raw_event_id,
    ingestion_time  as inserted_at
from 
    filtering