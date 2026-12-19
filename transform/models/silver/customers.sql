{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='customer_id',
    on_schema_change='append_new_columns'
  )
}}

SELECT
    customer_id,
    name,
    email,
    tier,
    created_at,
    updated_at,
    (__deleted = 'true') AS is_deleted,
    __op AS last_op,
    __lsn AS last_lsn
FROM {{ source('bronze', 'customers') }}
{% if is_incremental() %}
WHERE __lsn > (SELECT coalesce(max(last_lsn), 0) FROM {{ this }})
{% endif %}
QUALIFY row_number() OVER (
    PARTITION BY customer_id
    ORDER BY __lsn DESC
) = 1
