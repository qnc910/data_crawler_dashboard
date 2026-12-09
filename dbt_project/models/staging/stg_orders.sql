WITH source AS (
    SELECT * FROM {{ source('raw', 'orders') }}
),

deduped AS (
    SELECT
        TRIM(order_id) AS order_id,
        TRIM(customer_id) AS customer_id,
        TRY_CAST(order_timestamp AS TIMESTAMP) AS order_timestamp,
        CAST(TRY_CAST(order_timestamp AS TIMESTAMP) AS DATE) AS order_date,
        LOWER(TRIM(status)) AS order_status,
        LOWER(TRIM(channel)) AS sales_channel,
        ROUND(COALESCE(CAST(shipping_fee_gbp AS DOUBLE), 0.0), 2) AS shipping_fee_gbp,
        TRY_CAST(ingested_at AS TIMESTAMP) AS ingested_at
    FROM source
    WHERE order_id IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY TRIM(order_id)
        ORDER BY TRY_CAST(ingested_at AS TIMESTAMP) DESC NULLS LAST
    ) = 1
)

SELECT * FROM deduped
