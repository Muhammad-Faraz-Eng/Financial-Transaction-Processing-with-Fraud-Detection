{{
    config(
        materialized='incremental',
        unique_key='transaction_id',
        schema='silver',
        alias='silv_transaction',
        incremental_strategy='merge'
    )
}}
-- 1️⃣ TYPECAST (NO INT — KEEP UUID AS STRING) + VALIDATION RULES
with typecasting as (
    select
        transaction_id::text as transaction_id,
        account_id::text as account_id,
        merchant_id::text as merchant_id,
        amount,
        currency::text as currency,
        status::text as status,
        event_timestamp,
        geo_latitude,
        geo_longitude,
        raw_event_id,
        inserted_at::timestamptz as inserted_at,

        case 
            when

            transaction_id is null
            or trim(transaction_id) = ''

            or account_id is null
            or trim(account_id) = ''

            or trim(merchant_id) = ''
            or merchant_id is null

            or currency is null
            or trim(currency) = ''

            or amount is null
            or event_timestamp is null
            or geo_latitude is null
            or geo_longitude is null

            or status is null
            or trim(status) = ''

            then true
            else false
        end as bad_data_flag

    from 
        {{ref('bronze_transaction')}}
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
        row_number() over(partition by transaction_id order by inserted_at desc ) as rn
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