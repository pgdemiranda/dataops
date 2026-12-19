{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['order_date', 'customer_tier'],
    partition_by='order_date'
  )
}}

SELECT
    o.order_date,
    c.tier AS customer_tier,
    count(*) AS orders_count,
    count(*) FILTER (WHERE o.status IN ('paid', 'shipped', 'delivered')) AS
    confirmed_orders,
    count(*) FILTER (WHERE o.payment_method = 'pix') AS pix_orders,
    count(*) FILTER (WHERE o.payment_method = 'card') AS card_orders,
    round(sum(o.amount), 2) AS gross_revenue,
    round(avg(o.amount), 2) AS avg_ticket
FROM {{ ref('orders') }} AS o
INNER JOIN {{ ref('customers') }} AS c
    ON o.customer_id = c.customer_id
WHERE NOT o.is_deleted
GROUP BY ALL
