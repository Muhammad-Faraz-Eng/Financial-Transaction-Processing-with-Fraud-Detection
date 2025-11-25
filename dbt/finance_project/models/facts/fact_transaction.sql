{{
    config(
        materialized='incremental',
        unique_key='transaction_id',
        schema='gold',
        alias='fact_transaction'
    )
}}

with src as (
    select
        {{ dbt_utils.generate_surrogate_key(['t.transaction_id', 't.inserted_at']) }} as surrogate_key,
        t.transaction_id,
        t.amount,
        t.currency,
        t.event_timestamp,
        a.surrogate_key as account_sk,
        c.surrogate_key as customer_sk,
        m.surrogate_key as merchant_sk,
        cd.surrogate_key as card_sk,
        nt.surrogate_key as nation_sk,
        rg.surrogate_key as region_sk,
        t.inserted_at as inserted_at,
        current_timestamp as loaded_at
    from {{ref('silver_transaction')}} t
    left join {{ref('dim_account_scd2')}} a
        on t.account_id = a.account_id and a.is_current = true
     left join {{ref('dim_customer_scd2')}} c
        on a.customer_id = c.customer_id and c.is_current = true
    left join {{ref('dim_merchant_scd2')}} m
        on t.merchant_id = m.merchant_id and m.is_current = true
    left join {{ref('dim_card_scd2')}} cd
        on t.account_id  = cd.account_id  and cd.is_current = true
    left join {{ref('dim_nation_scd2')}} nt
        on c.nation_id = nt.nation_id and nt.is_current = true
    left join {{ref('dim_region_scd2')}} rg
        on nt.region_id = rg.region_id and rg.is_current = true
   
)

select * from src 
{% if is_incremental() %}
where inserted_at > (
    select coalesce(max(inserted_at) , '1990-01-01'::timestamptz)
    from {{ this }}
)
{% endif %}
