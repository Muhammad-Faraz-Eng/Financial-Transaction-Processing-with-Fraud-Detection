{{
    config(
        materialized='incremental',
        unique_key='dispute_id',
        schema='gold',
        alias='fact_dispute'
    )
}}

with src as (
    select 
        {{ dbt_utils.generate_surrogate_key(['d.dispute_id' , 'd.inserted_at']) }} as surrogate_key,
        d.dispute_id,
        c.surrogate_key as customer_sk,
        m.surrogate_key as merchant_sk,
        {{ dbt_utils.generate_surrogate_key(['t.transaction_id','t.inserted_at']) }} as transaction_sk,
        1 as dispute_exists,
        (d.resolution_date::date - t.event_timestamp::date) as resolution_days,
        d.inserted_at as inserted_at,
        current_timestamp as loaded_at
    from {{ ref('silver_dispute') }} d
    left join {{ ref('silver_transaction') }} t 
        on d.transaction_id = t.transaction_id 
    left join {{ ref('dim_account_scd2') }} a
        on t.account_id = a.account_id and a.is_current = true
    left join {{ ref('dim_customer_scd2') }} c
        on a.customer_id = c.customer_id and c.is_current = true
    left join {{ ref('dim_merchant_scd2') }} m
        on t.merchant_id = m.merchant_id and m.is_current = true
)

select * from src 
{% if is_incremental() %}
where inserted_at > (
    select coalesce(max(inserted_at) , '1990-01-01'::timestamptz)
    from {{ this }}
)
{% endif %}
