WITH refunds AS (

    SELECT *
    FROM {{ ref('stg_google_sheets__support_refunds_disputes') }}

),

orders AS (

    SELECT
        order_id,
        total_amount
    FROM {{ ref('stg_supabase__orders') }}

),

enriched AS (

    SELECT
        refunds.*,
        orders.total_amount AS order_total_amount

    FROM refunds
    LEFT JOIN orders
        ON refunds.order_id = orders.order_id

),

aggregated AS (

    SELECT
        order_id,

        -- Support ticket counts
        COUNT(*) AS support_ticket_count,

        COUNT(CASE
            WHEN status = 'Approved' THEN 1
        END) AS approved_refund_count,

        COUNT(CASE
            WHEN status = 'Pending' THEN 1
        END) AS pending_refund_count,

        -- Refund classification
        COUNT(CASE
            WHEN refund_amount = order_total_amount THEN 1
        END) AS full_refund_count,

        COUNT(CASE
            WHEN refund_amount < order_total_amount THEN 1
        END) AS partial_refund_count,

        -- Recorded refund exposure
        SUM(refund_amount) AS total_refund_amount,

        SUM(CASE
            WHEN status = 'Approved' THEN refund_amount
            ELSE 0
        END) AS approved_refund_amount,

        SUM(CASE
            WHEN status = 'Pending' THEN refund_amount
            ELSE 0
        END) AS pending_refund_amount,

        MAX(order_total_amount) AS order_total_amount,

        -- Support ticket timestamps
        MIN(created_at) AS first_support_ticket_at,
        MAX(created_at) AS last_support_ticket_at

    FROM enriched
    GROUP BY order_id

),

final AS (

    SELECT
        order_id,
        support_ticket_count,
        approved_refund_count,
        pending_refund_count,
        full_refund_count,
        partial_refund_count,
        total_refund_amount,
        approved_refund_amount,
        pending_refund_amount,

        -- Refund exposure relative to order value
        ROUND(
            total_refund_amount
            / NULLIF(order_total_amount, 0) * 100,
            2
        ) AS refund_percentage,

        -- Refund status indicators
        approved_refund_count > 0 AS has_approved_refund,
        pending_refund_count > 0 AS has_pending_refund,

        first_support_ticket_at,
        last_support_ticket_at

    FROM aggregated

)

SELECT *
FROM final