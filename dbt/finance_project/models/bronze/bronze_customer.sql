{{
    config(materialized='incremental',
        schema='bronze',
        alias='customer'
    )
}}

with filtering as(
    select 
        {{flatten('data','phone')}} as phone,
        {{flatten('data','nation_id')}} as nation_id,
        {{flatten('data','customer_id')}} as customer_id,
        {{flatten('data','bad_data_flag')}}::boolean as bad_data_flag,
        {{flatten('data','customer_name')}} as customer_name,
        {{flatten('data','customer_email')}} as customer_email,
        event_id as raw_event_id,
        ingestion_time ::timestamptz as ingestion_time
    from
        {{
            source('raw','events')
        }}
    where event_type= 'customer'
    {% if is_incremental() %}
    and ingestion_time  > (
        select coalesce(max(inserted_at::timestamptz), '1970-01-01'::timestamptz )
        from {{this}}
    )
    {% endif %}

)

select 
    customer_id,
    customer_name,
    customer_email,
    nation_id,                        
    phone,
    bad_data_flag,
    raw_event_id ,
    ingestion_time as inserted_at
from
    filtering