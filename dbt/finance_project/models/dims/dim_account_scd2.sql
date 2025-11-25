{{
    config(
        materialized='incremental',
        unique_key='surrogate_key',
        schema='gold',
        alias='dim_account',
        post_hook=[
            """
            update {{ this }} t
            set is_current = false,
                effective_to = current_timestamp
            where is_current = true
              and exists (
                select 1 from {{ ref('silver_account') }} s
                where s.account_id = t.account_id
                  and (
                    s.customer_id <> t.customer_id or
                    s.card_type <> t.card_type or
                    s.card_limit <> t.card_limit or
                    s.expiry_date <> t.expiry_date
                  )
              )
            """
        ]
    )
}}

with source as (
    select 
        *,
        {{ dbt_utils.generate_surrogate_key(['account_id', 'inserted_at']) }} as surrogate_key,
        current_timestamp as effective_from,
        null::timestamptz as effective_to,
        true as is_current
    from {{ ref('silver_account') }}
),

updates as (
    {% if is_incremental() %}
    select s.*
    from source s
    left join {{ this }} t
        on s.account_id = t.account_id
        and t.is_current = true
    where t.account_id is null
        or s.customer_id <> t.customer_id
        or s.card_type <> t.card_type
        or s.card_limit <> t.card_limit
        or s.expiry_date <> t.expiry_date
    {% else %}
    select * from source
    {% endif %}
)

select * from updates
