{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='order_id',
    partition_by='order_date',
    on_schema_change='append_new_columns'
  )
}}

SELECT
    order_id,
    customer_id,
    status,
    amount,
    currency,
    coalesce(payment_method, 'unknown') AS payment_method,
    CAST(created_at AS DATE) AS order_date,
    created_at,
    updated_at,
    (__deleted = 'true') AS is_deleted,
    __op AS last_op,
    __lsn AS last_lsn
FROM {{ source('bronze', 'orders') }}
{% if is_incremental() %}
WHERE __lsn > (SELECT coalesce(max(last_lsn), 0) FROM {{ this }})
{% endif %}
QUALIFY row_number() OVER (
    PARTITION BY order_id
    ORDER BY __lsn DESC
) = 1
