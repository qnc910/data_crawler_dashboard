SELECT
    COALESCE(category, 'Uncategorized') AS category,
    COUNT(DISTINCT order_id) AS orders_count,
    SUM(quantity) AS total_units_sold,
    ROUND(SUM(CASE WHEN order_status = 'completed' THEN net_item_amount_gbp ELSE 0.0 END), 2) AS realized_revenue_gbp,
    ROUND(AVG(unit_price_gbp), 2) AS avg_unit_price_gbp,
    ROUND(AVG(discount_pct) * 100, 2) AS avg_discount_pct
FROM {{ ref('fct_order_items') }}
GROUP BY 1
ORDER BY realized_revenue_gbp DESC
