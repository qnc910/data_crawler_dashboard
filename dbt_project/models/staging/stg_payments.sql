WITH source AS (
    SELECT * FROM {{ source('raw', 'payments') }}
),

cleaned AS (
    SELECT
        TRIM(payment_id) AS payment_id,
        TRIM(order_id) AS order_id,
        LOWER(TRIM(payment_method)) AS payment_method,
        LOWER(TRIM(payment_status)) AS payment_status,
        ROUND(CAST(amount_gbp AS DOUBLE), 2) AS amount_gbp,
        TRY_CAST(paid_at AS TIMESTAMP) AS paid_at
    FROM source
    WHERE payment_id IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY TRIM(payment_id)
        ORDER BY TRY_CAST(paid_at AS TIMESTAMP) DESC NULLS LAST
    ) = 1
)

SELECT * FROM cleaned
