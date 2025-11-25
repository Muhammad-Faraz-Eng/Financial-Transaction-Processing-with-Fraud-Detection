{{
    config(
        materialized='incremental',
        unique_key='surrogate_key',
        schema='gold',
        alias='fact_fraud'
    )
}}

with src as (
    select 
        {{ dbt_utils.generate_surrogate_key(['f.fraud_id' , 'f.inserted_at']) }} as surrogate_key,
        f.fraud_id,
        f.fraud_score,
        t.transaction_id,
        {{ dbt_utils.generate_surrogate_key(['t.transaction_id','t.inserted_at']) }} as transaction_sk,
        c.surrogate_key as customer_sk,
        f.inserted_at as inserted_at,
        current_timestamp as loaded_at
    from {{ ref('silver_fraud') }} f
    left join {{ ref('silver_transaction') }} t 
        on t.transaction_id = f.transaction_id
    left join {{ ref('dim_account_scd2') }} a
        on t.account_id = a.account_id and a.is_current = true
    left join {{ ref('dim_customer_scd2') }} c
        on a.customer_id = c.customer_id and c.is_current = true
)

select * from src 
{% if is_incremental() %}
where inserted_at > (
    select coalesce(max(inserted_at) , '1990-01-01'::timestamptz)
    from {{ this }}
)
{% endif %}
