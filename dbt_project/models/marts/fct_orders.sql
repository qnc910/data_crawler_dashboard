WITH orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
),

item_totals AS (
    SELECT
        order_id,
        COUNT(*) AS line_item_count,
        SUM(quantity) AS total_units,
        ROUND(SUM(net_item_amount_gbp), 2) AS net_items_amount_gbp
    FROM {{ ref('stg_order_items') }}
    GROUP BY order_id
),

payments AS (
    SELECT
        order_id,
        payment_method,
        payment_status,
        amount_gbp AS paid_amount_gbp,
        paid_at
    FROM {{ ref('stg_payments') }}
    QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY paid_at DESC NULLS LAST) = 1
)

SELECT
    o.order_id,
    o.customer_id,
    o.order_date,
    o.order_timestamp,
    o.order_status,
    o.sales_channel,
    o.shipping_fee_gbp,
    COALESCE(i.line_item_count, 0) AS line_item_count,
    COALESCE(i.total_units, 0) AS total_units,
    COALESCE(i.net_items_amount_gbp, 0.0) AS net_items_amount_gbp,
    ROUND(COALESCE(i.net_items_amount_gbp, 0.0) + o.shipping_fee_gbp, 2) AS total_order_amount_gbp,
    p.payment_method,
    p.payment_status,
    p.paid_amount_gbp,
    p.paid_at
FROM orders o
LEFT JOIN item_totals i ON o.order_id = i.order_id
LEFT JOIN payments p ON o.order_id = p.order_id
