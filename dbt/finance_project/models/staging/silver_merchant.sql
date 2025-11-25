{{
    config(
        materialized='incremental',
        unique_key='merchant_id',
        schema='silver',
        alias='silv_merchant',
        incremental_strategy='merge'
    )
}}
-- 1️⃣ TYPECAST (NO INT — KEEP UUID AS STRING) + VALIDATION RULES
with typecasting as (
    select
        merchant_id::text as merchant_id,
        merchant_name::text as merchant_name,
        category::text as category,
        nation_id::text as nation_id,
        raw_event_id,
        inserted_at::timestamptz as inserted_at,

        case 
            when

            merchant_name is null
            or trim(merchant_name) = ''

            or category is null
            or trim(category) = ''

            or trim(merchant_id) = ''
            or merchant_id is null
            
            or nation_id is null
            or trim(nation_id) = ''

            then true
            else false
        end as bad_data_flag

    from 
        {{ref('bronze_merchant')}}
),
-- 2️⃣ FILTER CLEAN DATA ONLY
cleandata as (
    select *
    from typecasting
    where bad_data_flag = false  
),

-- 3️⃣ REMOVE DUPLICATES BASED ON MOST RECENT EVENT
dedupli as(
    select
        *,
        row_number() over(partition by merchant_id order by inserted_at desc ) as rn
    from  cleandata
),
-- 4️⃣ KEEP MOST RECENT ROW PER CUSTOMER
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