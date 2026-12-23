WITH approved_refunds AS (

    SELECT
        order_id,
        SUM(refund_amount) AS total_approved_refunds

    FROM {{ ref('stg_google_sheets__support_refunds_disputes') }}

    WHERE status = 'Approved'

    GROUP BY order_id

),

successful_payments AS (

    SELECT
        order_id,
        SUM(amount) AS total_successful_payments

    FROM {{ ref('stg_supabase__payments') }}

    WHERE payment_status = 'Succeeded'

    GROUP BY order_id

)

SELECT
    r.order_id,
    r.total_approved_refunds,
    p.total_successful_payments

FROM approved_refunds AS r

LEFT JOIN successful_payments AS p
    ON r.order_id = p.order_id

WHERE

    -- Approved refund without a successful payment
    p.order_id IS NULL

    -- Cumulative approved refunds exceed successful payments
    OR r.total_approved_refunds > p.total_successful_payments