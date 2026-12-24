WITH payments AS (

    SELECT *
    FROM {{ ref('stg_supabase__payments') }}

),

aggregated AS (

    SELECT
        order_id,
        currency,

        COUNT(*) AS payment_attempt_count,

        COUNT(CASE
            WHEN payment_status = 'Succeeded' THEN 1
        END) AS successful_payment_count,

        COUNT(CASE
            WHEN payment_status = 'Failed' THEN 1
        END) AS failed_payment_count,

        COUNT(*) - 1 AS payment_retry_count,


        SUM(CASE
            WHEN payment_status = 'Succeeded' THEN amount
            ELSE 0
        END) AS successful_payment_amount,

        
        MIN(created_at) AS first_payment_attempt_at,

        MIN(CASE
            WHEN payment_status = 'Succeeded' THEN created_at
        END) AS successful_payment_at

    FROM payments
    GROUP BY order_id, currency

),

final AS (

    SELECT
        *,
        successful_payment_count > 0 AS has_successful_payment

    FROM aggregated

)

SELECT *
FROM final