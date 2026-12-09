WITH source AS (
    SELECT * FROM {{ source('raw', 'stream_events') }}
)

SELECT
    TRIM(event_id) AS event_id,
    LOWER(TRIM(event_type)) AS event_type,
    TRIM(order_id) AS order_id,
    TRIM(customer_id) AS customer_id,
    TRIM(product_id) AS product_id,
    LOWER(TRIM(channel)) AS channel,
    ROUND(COALESCE(CAST(amount_gbp AS DOUBLE), 0.0), 2) AS amount_gbp,
    TRY_CAST(event_timestamp AS TIMESTAMP) AS event_timestamp
FROM source
WHERE event_id IS NOT NULL
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY TRIM(event_id)
    ORDER BY TRY_CAST(event_timestamp AS TIMESTAMP) DESC NULLS LAST
) = 1
