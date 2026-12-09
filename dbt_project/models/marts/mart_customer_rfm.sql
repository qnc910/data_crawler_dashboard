WITH completed_orders AS (
    SELECT
        customer_id,
        COUNT(*) AS frequency_orders,
        ROUND(SUM(total_order_amount_gbp), 2) AS monetary_gbp,
        MAX(order_date) AS last_order_date
    FROM {{ ref('fct_orders') }}
    WHERE order_status = 'completed'
    GROUP BY customer_id
),

max_date_ref AS (
    SELECT COALESCE(MAX(order_date), CURRENT_DATE) AS ref_date
    FROM {{ ref('fct_orders') }}
)

SELECT
    c.customer_id,
    c.full_name,
    c.city,
    c.country,
    c.customer_segment,
    COALESCE(o.frequency_orders, 0) AS frequency_orders,
    COALESCE(o.monetary_gbp, 0.0) AS monetary_gbp,
    o.last_order_date,
    CASE
        WHEN o.last_order_date IS NULL THEN NULL
        ELSE DATEDIFF('day', o.last_order_date, r.ref_date)
    END AS recency_days,
    CASE
        WHEN COALESCE(o.frequency_orders, 0) = 0 THEN 'No Completed Orders'
        WHEN DATEDIFF('day', o.last_order_date, r.ref_date) <= 21 AND o.frequency_orders >= 4 THEN 'Champions'
        WHEN o.frequency_orders >= 3 THEN 'Loyal'
        WHEN DATEDIFF('day', o.last_order_date, r.ref_date) > 45 THEN 'At Risk'
        ELSE 'Active'
    END AS rfm_segment
FROM {{ ref('dim_customers') }} c
LEFT JOIN completed_orders o ON c.customer_id = o.customer_id
CROSS JOIN max_date_ref r
ORDER BY monetary_gbp DESC
