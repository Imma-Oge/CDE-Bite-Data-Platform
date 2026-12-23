SELECT
    s.ticket_id,
    s.order_id,
    s.created_at,
    o.placed_at,
    s.refund_amount,
    o.total_amount

FROM {{ ref('stg_google_sheets__support_refunds_disputes') }} AS s

INNER JOIN {{ ref('stg_supabase__orders') }} AS o
    ON s.order_id = o.order_id

WHERE

    -- Support ticket cannot precede order placement
    s.created_at < o.placed_at

    -- Refund cannot exceed the associated order value
    OR s.refund_amount > o.total_amount