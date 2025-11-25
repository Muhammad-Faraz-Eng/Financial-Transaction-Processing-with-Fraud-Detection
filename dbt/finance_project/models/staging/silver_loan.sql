{{
    config(
        materialized='incremental',
        unique_key='loan_id',
        schema='silver',
        alias='silv_loan',
        incremental_strategy='merge'
    )
}}
-- 1️⃣ TYPECAST (NO INT — KEEP UUID AS STRING) + VALIDATION RULES
with typecasting as (
    select
        loan_id::text as loan_id,
        customer_id::text as customer_id,
        loan_amount,
        interest_rate,
        raw_event_id,
        inserted_at::timestamptz as inserted_at,

        case 
            when

            loan_id is null
            or trim(loan_id) = ''
            
            or customer_id is null
            or trim(customer_id) = ''

            or loan_amount is null
            or interest_rate is null

            then true
            else false
        end as bad_data_flag

    from 
        {{ref('bronze_loan')}}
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
        row_number() over(partition by loan_id order by inserted_at desc ) as rn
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