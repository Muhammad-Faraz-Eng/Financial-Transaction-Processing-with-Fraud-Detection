{{
    config(
        materialized='incremental',
        unique_key='dispute_id',
        schema='silver',
        alias='silv_dispute',
        incremental_strategy='merge'
    )
}}
-- 1️⃣ TYPECAST (NO INT — KEEP UUID AS STRING) + VALIDATION RULES
with typecasting as (
    select
        dispute_id::text as dispute_id,
        transaction_id::text as transaction_id,
        reason::text as reason,
        status::text as status,
        resolution_date,
        raw_event_id,
        inserted_at::timestamptz as inserted_at,


        case 
            when

            dispute_id is null
            or trim(dispute_id) = ''
            
            or transaction_id is null
            or trim(transaction_id) = ''

            or trim(reason) = ''
            or reason is null

            or resolution_date is null

            or status is null
            or trim(status) = ''

            then true
            else false
        end as bad_data_flag

    from 
        {{ref('bronze_dispute')}}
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
        row_number() over(partition by dispute_id order by inserted_at desc ) as rn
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