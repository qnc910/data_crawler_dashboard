SELECT
    oi.order_item_id,
    oi.order_id,
    o.customer_id,
    o.order_date,
    o.order_status,
    o.sales_channel,
    oi.product_id,
    p.category,
    oi.quantity,
    oi.unit_price_gbp,
    oi.discount_pct,
    oi.net_item_amount_gbp
FROM {{ ref('stg_order_items') }} oi
INNER JOIN {{ ref('stg_orders') }} o ON oi.order_id = o.order_id
LEFT JOIN {{ ref('stg_products') }} p ON oi.product_id = p.product_id
