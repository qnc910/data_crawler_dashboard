WITH source AS (
    SELECT * FROM {{ source('raw', 'order_items') }}
),

cleaned AS (
    SELECT
        TRIM(order_item_id) AS order_item_id,
        TRIM(order_id) AS order_id,
        TRIM(product_id) AS product_id,
        CAST(quantity AS INTEGER) AS quantity,
        ROUND(CAST(unit_price_gbp AS DOUBLE), 2) AS unit_price_gbp,
        ROUND(COALESCE(CAST(discount_pct AS DOUBLE), 0.0), 4) AS discount_pct,
        ROUND(
            CAST(quantity AS INTEGER)
            * CAST(unit_price_gbp AS DOUBLE)
            * (1.0 - COALESCE(CAST(discount_pct AS DOUBLE), 0.0)),
            2
        ) AS net_item_amount_gbp
    FROM source
    WHERE order_item_id IS NOT NULL
      AND quantity > 0
      AND unit_price_gbp >= 0
)

SELECT * FROM cleaned
