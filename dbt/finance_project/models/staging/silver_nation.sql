{{
    config(
        materialized='incremental',
        unique_key='nation_id',
        schema='silver',
        alias='silv_nation',
        incremental_strategy='merge'
    )
}}

with typecasting as (
    select 
        nation_id::text as nation_id,
        nation_name::text as nation_name,
        region_id::text as region_id,

        {{ flatten('extra_attributes', 'extra_attributes') }} as extra_attributes,

        raw_event_id,
        inserted_at::timestamptz as inserted_at,

        case 
            when nation_id is null or trim(nation_id) = ''
            or nation_name is null or trim(nation_name) = ''
            or region_id is null or trim(region_id) = ''
            or extra_attributes is null
            then true
            else false
        end as bad_data_flag
    from {{ ref('bronze_nation') }}
),

cleandata as (
    select *
    from typecasting
    where bad_data_flag = false
),

dedupli as (
    select *,
        row_number() over(partition by nation_id order by inserted_at desc) as rn
    from cleandata
),

final_data as (
    select *
    from dedupli
    where rn = 1
)

select *
from final_data

{% if is_incremental() %}
where inserted_at > (
    select coalesce(max(inserted_at), '1970-01-01'::timestamptz)
    from {{ this }}
)
{% endif %}
