{{
    config(
        materialized='incremental',
        unique_key='surrogate_key',
        schema='gold',
        alias='dim_card',
        post_hook=[
            """
            update {{ this }} t
            set is_current = false,
                effective_to = current_timestamp
            where is_current = true
              and exists (
                select 1 from {{ ref('silver_card') }} s
                where s.card_id = t.card_id
                  and (
                    s.account_id <> t.account_id or
                    s.card_type <> t.card_type or
                    s.credit_limit <> t.credit_limit or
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
        {{ dbt_utils.generate_surrogate_key(['card_id', 'inserted_at']) }} as surrogate_key,
        current_timestamp as effective_from,
        null::timestamptz as effective_to,
        true as is_current
    from {{ ref('silver_card') }}
),

updates as (
    {% if is_incremental() %}
    select s.*
    from source s
    left join {{ this }} t
        on s.card_id = t.card_id
        and t.is_current = true
    where t.card_id is null
        or s.account_id <> t.account_id
        or s.card_type <> t.card_type
        or s.credit_limit <> t.credit_limit
        or s.expiry_date <> t.expiry_date
    {% else %}
    select * from source
    {% endif %}
)

select * from updates
