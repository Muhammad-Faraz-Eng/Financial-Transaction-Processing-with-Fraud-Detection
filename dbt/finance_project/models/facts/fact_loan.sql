{{
    config(
        materialized='incremental',
        unique_key='surrogate_key',
        schema='gold',
        alias='fact_loan'
    )
}}

with src as (
    select
        {{ dbt_utils.generate_surrogate_key(['l.loan_id', 'l.inserted_at']) }} as surrogate_key,
        l.loan_id,
        c.surrogate_key as customer_sk,
        l.loan_amount,
        l.interest_rate,
        l.inserted_at,
        current_timestamp as loaded_at
    from {{ ref('silver_loan') }} l
    left join {{ ref('dim_customer_scd2') }} c
        on l.customer_id = c.customer_id 
        and c.is_current = true
)

select * from src
{% if is_incremental() %}
where inserted_at > (
    select coalesce(max(inserted_at), '1970-01-01'::timestamptz)
    from {{this}}
)
{% endif %}
