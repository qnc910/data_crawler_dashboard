SELECT
    order_date,
    COUNT(*) AS total_orders,
    SUM(CASE WHEN order_status = 'completed' THEN 1 ELSE 0 END) AS completed_orders,
    SUM(total_units) AS total_units_sold,
    ROUND(SUM(CASE WHEN order_status = 'completed' THEN total_order_amount_gbp ELSE 0.0 END), 2) AS realized_revenue_gbp,
    ROUND(AVG(CASE WHEN order_status = 'completed' THEN total_order_amount_gbp END), 2) AS avg_order_value_gbp
FROM {{ ref('fct_orders') }}
GROUP BY order_date
ORDER BY order_date
