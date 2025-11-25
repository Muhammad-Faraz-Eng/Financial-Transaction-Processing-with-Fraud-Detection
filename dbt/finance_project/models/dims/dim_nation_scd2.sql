{{
    config(
        materialized='incremental',
        unique_key='surrogate_key',
        schema='gold',
        alias='dim_nation',
        post_hook=[
            """
            update {{ this }} t
            set is_current = false,
                effective_to = current_timestamp
            where is_current = true
              and exists (
                select 1 from {{ ref('silver_nation') }} s
                where s.nation_id = t.nation_id
                  and (s.nation_name <> t.nation_name or s.region_id <> t.region_id)
              )
            """
        ]
    )
}}

with source as (
    select 
        *,
        {{ dbt_utils.generate_surrogate_key(['nation_id', 'inserted_at']) }} as surrogate_key,
        current_timestamp as effective_from,
        null::timestamptz as effective_to,
        true as is_current
    from {{ ref('silver_nation') }}
),

updates as (
    {% if is_incremental() %}
    select s.*
    from source s
    left join {{ this }} t
        on s.nation_id = t.nation_id
        and t.is_current = true
    where t.nation_id is null
        or s.nation_name <> t.nation_name
        or s.region_id <> t.region_id
    {% else %}
    select * from source
    {% endif %}
)

select * from updates
