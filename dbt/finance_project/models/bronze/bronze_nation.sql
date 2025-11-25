{{
    config(materialized='incremental',
        schema='bronze',
        alias='nation'
    )
}}

with filtering as (
    select 
        {{flatten('data', 'nation_id')}} as nation_id,
        {{flatten('data', 'nation_name')}} as nation_name,
        {{flatten('data', 'region_id')}} as region_id,
        {{flatten('data', 'extra_attributes')}}::jsonb as  extra_attributes,
        {{flatten('data', 'bad_data_flag')}}::boolean as bad_data_flag,
        event_id as raw_event_id,
        ingestion_time  ::timestamptz as ingestion_time
    from
        {{
            source("raw","events")
        }}
    where 
        event_type = 'nation'
    {% if is_incremental() %}
    and ingestion_time  > (
            select coalesce(max(inserted_at::timestamptz), '1970-01-01'::timestamptz)
            from {{ this }}
    )
    {% endif %}
)

select 
    nation_id,
    nation_name,
    region_id,
    extra_attributes,
    bad_data_flag,
    raw_event_id,
    ingestion_time as inserted_at
from filtering