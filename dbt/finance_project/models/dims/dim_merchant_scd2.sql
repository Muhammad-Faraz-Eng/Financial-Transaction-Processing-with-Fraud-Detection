{{
    config(
        materialized='incremental',
        unique_key='surrogate_key',
        schema='gold',
        alias='dim_merchant',
        post_hook=[
            """
            update {{ this }} t
            set is_current = false,
                effective_to = current_timestamp
            where is_current = true
              and exists (
                select 1 from {{ ref('silver_merchant') }} s
                where s.merchant_id = t.merchant_id
                  and (
                    s.merchant_name <> t.merchant_name or
                    s.category <> t.category or
                    s.nation_id <> t.nation_id
                  )
              )
            """
        ]
    )
}}

with source as (
    select 
        *,
        {{ dbt_utils.generate_surrogate_key(['merchant_id', 'inserted_at']) }} as surrogate_key,
        current_timestamp as effective_from,
        null::timestamptz as effective_to,
        true as is_current
    from {{ ref('silver_merchant') }}
),

updates as (
    {% if is_incremental() %}
    select s.*
    from source s
    left join {{ this }} t
        on s.merchant_id = t.merchant_id
        and t.is_current = true
    where t.merchant_id is null
        or s.merchant_name <> t.merchant_name
        or s.category <> t.category
    {% else %}
    select * from source
    {% endif %}
)

select * from updates
