-- Singular test: ensure no order has a negative total order amount.
SELECT
    order_id,
    total_order_amount_gbp
FROM {{ ref('fct_orders') }}
WHERE total_order_amount_gbp < 0
