{{
    config(
        materialized='incremental',
        unique_key='surrogate_key',
        schema='gold',
        alias='dim_region',
        post_hook=[
            """
            update {{ this }} t
            set is_current = false,
                effective_to = current_timestamp
            where is_current = true
              and exists (
                select 1 from {{ ref('silver_region') }} s
                where s.region_id = t.region_id
                  and (
                    s.region_name <> t.region_name or
                    s.region_desc <> t.region_desc
                  )
              )
            """
        ]
    )
}}

with source as (
    select 
        *,
        {{ dbt_utils.generate_surrogate_key(['region_id', 'inserted_at']) }} as surrogate_key,
        current_timestamp as effective_from,
        null::timestamptz as effective_to,
        true as is_current
    from {{ ref('silver_region') }}
),

updates as (
    {% if is_incremental() %}
    select s.*
    from source s
    left join {{ this }} t
        on s.region_id = t.region_id
        and t.is_current = true
    where t.region_id is null
        or s.region_name <> t.region_name
    {% else %}
    select * from source
    {% endif %}
)

select * from updates
