SELECT
    customer_id,
    full_name,
    email,
    city,
    country,
    signup_date,
    customer_segment,
    updated_at
FROM {{ ref('stg_customers') }}
