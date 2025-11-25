{{ config(
    materialized='incremental',
    schema='bronze',
    alias='region'
) }}



with filtering as (
    select 
        {{flatten('data', 'region_id')}} as region_id,
        {{flatten('data', 'region_name')}} as region_name,
        {{flatten('data', 'region_desc')}} as region_desc,
        {{flatten('data', 'bad_data_flag')}}::boolean as bad_data_flag,
        event_id as raw_event_id,
        ingestion_time ::timestamptz as ingestion_time
    from 
        {{
            source('raw' , 'events')
        }}
    where 
        event_type = 'region'
    {% if is_incremental() %}
        and ingestion_time > (
            select coalesce(max(inserted_at::timestamptz), '1970-01-01'::timestamptz) 
            from {{ this }})
    {% endif %}
)

select 
    region_id,
    region_name,
    region_desc,
    bad_data_flag,
    raw_event_id,
    ingestion_time as inserted_at  
from filtering