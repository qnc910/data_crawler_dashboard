SELECT
    product_id,
    product_title,
    category,
    price_gbp,
    price_tier,
    rating,
    in_stock,
    stock_qty_est,
    product_url,
    source_system,
    crawled_at
FROM {{ ref('stg_products') }}
