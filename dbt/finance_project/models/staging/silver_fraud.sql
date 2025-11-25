{{
    config(
        materialized='incremental',
        unique_key='fraud_id',
        schema='silver',
        alias='silv_fraud',
        incremental_strategy='merge'
    )
}}
-- 1️⃣ TYPECAST (NO INT — KEEP UUID AS STRING) + VALIDATION RULES
with typecasting as (
    select
        fraud_id::text as fraud_id,
        transaction_id::text as transaction_id,
        fraud_score,
        risk_level::text as risk_level,
        raw_event_id,
        inserted_at::timestamptz as inserted_at,

        case 
            when

            fraud_id is null
            or trim(fraud_id) = ''
            
            or transaction_id is null
            or trim(transaction_id) = ''

            or trim(risk_level) = ''
            or risk_level is null

            or fraud_score is null

            then true
            else false
        end as bad_data_flag

    from 
        {{ref('bronze_fraud')}}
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
        row_number() over(partition by fraud_id order by inserted_at desc ) as rn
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