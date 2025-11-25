{{
    config(
        materialized='incremental',
        unique_key='card_id',
        schema='silver',
        alias='silv_card',
        incremental_strategy='merge'
    )
}}
-- 1️⃣ TYPECAST (NO INT — KEEP UUID AS STRING) + VALIDATION RULES
with typecasting as (
    select
        card_id::text as card_id,
        account_id::text as account_id,
        card_type::text as card_type,
        credit_limit,   
        expiry_date,
        raw_event_id,
        inserted_at::timestamptz as inserted_at,

        case 
            when

            card_id is null
            or trim(card_id) = ''
            or card_type is null

            or trim(card_type) = ''
            or credit_limit is null

            or expiry_date is null
            
            or trim(account_id) = ''
            or account_id is null


            then true
            else false
        end as bad_data_flag

    from 
        {{ref('bronze_card')}}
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
        row_number() over(partition by card_id order by inserted_at desc ) as rn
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