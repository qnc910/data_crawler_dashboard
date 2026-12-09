WITH source AS (
    SELECT * FROM {{ source('raw', 'customers') }}
),

cleaned AS (
    SELECT
        TRIM(customer_id) AS customer_id,
        TRIM(full_name) AS full_name,
        LOWER(TRIM(email)) AS email,
        COALESCE(NULLIF(TRIM(city), ''), 'Unknown') AS city,
        TRIM(country) AS country,
        TRY_CAST(signup_date AS DATE) AS signup_date,
        LOWER(TRIM(customer_segment)) AS customer_segment,
        TRY_CAST(updated_at AS TIMESTAMP) AS updated_at
    FROM source
    WHERE customer_id IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY TRIM(customer_id)
        ORDER BY TRY_CAST(updated_at AS TIMESTAMP) DESC NULLS LAST
    ) = 1
)

SELECT * FROM cleaned
