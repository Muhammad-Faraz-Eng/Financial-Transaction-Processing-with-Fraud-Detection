    {{
    config(
        materialized='incremental',
        unique_key='customer_id',
        schema='silver',
        alias='silv_customer',
        incremental_strategy='merge'
    )
}}
-- 1️⃣ TYPECAST (NO INT — KEEP UUID AS STRING) + VALIDATION RULES
with typecasting as (
    select
        customer_id::text as customer_id,
        customer_name::text as customer_name,
        customer_email::text as customer_email,
        nation_id::text as nation_id,
        phone::text as phone,
        raw_event_id,
        inserted_at::timestamptz as inserted_at,

        case 
            when

            customer_email is null
            or customer_email Not like '%@%'
            or customer_email not like '%.%'
            or trim(customer_email) = ''

            or phone is null
            or trim(phone) = ''
            or regexp_replace(phone , '[^0-9]', '' ) is null
            or length(regexp_replace(phone, '[^0-9]', '')) < 10
            or length(regexp_replace(phone, '[^0-9]' , '')) > 15

            or trim(customer_id) = ''
            or customer_id is null
            
            or customer_name is null
            or trim(customer_name) = ''

            or nation_id is null
            or trim(nation_id) = ''

            then true
            else false
        end as bad_data_flag

    from 
        {{ref('bronze_customer')}}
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
        row_number() over(partition by customer_id order by inserted_at desc ) as rn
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