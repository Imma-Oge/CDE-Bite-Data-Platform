WITH payments AS (

    SELECT *
    FROM {{ ref('stg_supabase__payments') }}

),

orders AS (

    SELECT
        order_id,
        user_key,
        restaurant_key,
        courier_key,
        promotion_key,
        order_date_key,
        order_status,
        order_city,
        is_delivered,
        is_cancelled

    FROM {{ ref('fct_orders') }}

),

dates AS (

    SELECT
        date_key,
        full_date

    FROM {{ ref('dim_date') }}

),

final AS (

    SELECT
        -- Fact identifier
        payments.payment_id,

        -- Parent order identifier
        payments.order_id,

        -- Conformed dimension foreign keys
        orders.user_key,
        orders.restaurant_key,
        orders.courier_key,
        orders.promotion_key,

        -- Role-playing date dimension keys
        orders.order_date_key,

        payment_dates.date_key
            AS payment_date_key,

        -- Payment transaction reference
        payments.provider_txn_ref,

        -- Payment descriptive attributes
        payments.payment_method,
        payments.payment_status,
        payments.currency,
        payments.attempt_number,

        -- Order context
        orders.order_status,
        orders.order_city,
        orders.is_delivered,
        orders.is_cancelled,

        -- Payment timestamps
        payments.created_at,
        payments.updated_at,

        CAST(payments.created_at AS DATE)
            AS payment_date,

        -- Additive payment attempt count
        1 AS payment_attempt_count,

        -- Recorded attempted payment amount
        payments.amount AS payment_amount,

        -- Successful payment indicator
        payments.payment_status = 'Succeeded'
            AS is_successful_payment,

        -- Failed payment indicator
        payments.payment_status = 'Failed'
            AS is_failed_payment,

        -- Retry indicator
        payments.attempt_number > 1
            AS is_payment_retry,

        -- First attempt indicator
        payments.attempt_number = 1
            AS is_first_attempt,

        -- Successful payment count
        CASE
            WHEN payments.payment_status = 'Succeeded'
                THEN 1
            ELSE 0
        END AS successful_payment_count,

        -- Failed payment count
        CASE
            WHEN payments.payment_status = 'Failed'
                THEN 1
            ELSE 0
        END AS failed_payment_count,

        -- Payment retry count
        CASE
            WHEN payments.attempt_number > 1
                THEN 1
            ELSE 0
        END AS payment_retry_count,

        -- Successful payment amount
        CASE
            WHEN payments.payment_status = 'Succeeded'
                THEN payments.amount
            ELSE 0
        END AS successful_payment_amount,

        -- Failed payment attempt amount
        CASE
            WHEN payments.payment_status = 'Failed'
                THEN payments.amount
            ELSE 0
        END AS failed_payment_attempt_amount

    FROM payments

    LEFT JOIN orders
        ON payments.order_id = orders.order_id

    LEFT JOIN dates AS payment_dates
        ON CAST(payments.created_at AS DATE)
            = payment_dates.full_date

)

SELECT *
FROM final