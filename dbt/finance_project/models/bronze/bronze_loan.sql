{{
    config(materialized='incremental',
        schema='bronze',
        alias='loan'
    )
}}


with filtering as (
    select 
        {{flatten('data', 'loan_id')}} as loan_id,
        {{flatten('data', 'customer_id')}} as customer_id,
        {{flatten('data', 'loan_amount')}}::numeric as loan_amount,
        {{flatten('data', 'interest_rate')}}::numeric as interest_rate,
        {{flatten('data', 'bad_data_flag')}}::boolean as bad_data_flag,
        event_id as raw_event_id,
        ingestion_time  ::timestamptz as ingestion_time
    from 
        {{
            source('raw' , 'events')
        }}
    where 
        event_type = 'loan'
    {% if is_incremental() %}
        and ingestion_time  > (
            select coalesce(max(inserted_at::timestamptz), '1970-01-01'::timestamptz) 
            from {{ this }})
    {% endif %}
)

select 
    loan_id,
    customer_id,
    loan_amount,
    interest_rate,
    bad_data_flag,
    raw_event_id,
    ingestion_time as inserted_at  
from filtering