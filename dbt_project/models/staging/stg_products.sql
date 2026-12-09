WITH source AS (
    SELECT * FROM {{ source('raw', 'products') }}
),

deduped AS (
    SELECT
        TRIM(product_id) AS product_id,
        TRIM(title) AS product_title,
        TRIM(category) AS category,
        ROUND(CAST(price_gbp AS DOUBLE), 2) AS price_gbp,
        CAST(rating AS INTEGER) AS rating,
        CAST(in_stock AS BOOLEAN) AS in_stock,
        CAST(stock_qty_est AS INTEGER) AS stock_qty_est,
        TRIM(product_url) AS product_url,
        TRIM(source_system) AS source_system,
        TRY_CAST(crawled_at AS TIMESTAMP) AS crawled_at
    FROM source
    WHERE product_id IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY TRIM(product_id)
        ORDER BY TRY_CAST(crawled_at AS TIMESTAMP) DESC NULLS LAST
    ) = 1
)

SELECT
    product_id,
    product_title,
    category,
    price_gbp,
    CASE
        WHEN price_gbp < 20 THEN 'budget'
        WHEN price_gbp < 40 THEN 'mid_range'
        ELSE 'premium'
    END AS price_tier,
    rating,
    in_stock,
    stock_qty_est,
    product_url,
    source_system,
    crawled_at
FROM deduped
