{{
    config(
        materialized='incremental',
        unique_key='region_id',
        schema='silver',
        alias='silv_region',
        incremental_strategy='merge'
    )
}}
-- 1️⃣ TYPECAST (NO INT — KEEP UUID AS STRING) + VALIDATION RULES
with typecasting as(
    select
        region_id::text as region_id,
        region_name::text as region_name,
        region_desc::text as region_desc,

        raw_event_id,
        inserted_at::timestamptz as inserted_at,

        case when 
            
            region_id is null
            or trim(region_id) = '' 

            or region_name is null
            or trim(region_name) = ''
            
            then true
            else false
        end as bad_data_flag
    from {{ref("bronze_region")}}
),

dedupli as (
    select *,
    row_number() over(partition by region_id order by inserted_at desc) as rn
    from typecasting
),

-- 2️⃣ FILTER CLEAN DATA ONLY
final_data  as (
    select
        * 
    from dedupli
    where rn = 1 
)

-- 5️⃣ INCREMENTAL FILTERING
select * from final_data
{% if is_incremental() %}
    where inserted_at > (
        select   coalesce(max(inserted_at) , '1970-01-01'::timestamptz)
    from {{this}}
)
{% endif %}
