{{
    config(
        materialized='incremental',
        unique_key='surrogate_key',
        schema='gold',
        alias='dim_customer',
        post_hook=[
            """
            update {{ this }} t
            set is_current = false,
                effective_to = current_timestamp
            where is_current = true
              and exists (
                select 1 from {{ ref('silver_customer') }} s
                where s.customer_id = t.customer_id
                  and (
                    s.customer_name <> t.customer_name or
                    s.customer_email <> t.customer_email or
                    s.phone <> t.phone or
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
        {{ dbt_utils.generate_surrogate_key(['customer_id', 'inserted_at']) }} as surrogate_key,
        current_timestamp as effective_from,
        null::timestamptz as effective_to,
        true as is_current
    from {{ ref('silver_customer') }}
),

updates as (
    {% if is_incremental() %}
    select s.*
    from source s
    left join {{ this }} t
        on s.customer_id = t.customer_id
        and t.is_current = true
    where t.customer_id is null
        or s.customer_name <> t.customer_name
        or s.customer_email <> t.customer_email
        or s.phone <> t.phone
        or s.nation_id <> t.nation_id
    {% else %}
    select * from source
    {% endif %}
)

select * from updates
