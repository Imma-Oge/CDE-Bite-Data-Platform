SELECT *
FROM {{ ref('stg_supabase__orders') }}
WHERE

    -- BR-001: Delivered orders must have an assigned courier
    (
        order_status = 'Delivered'
        AND courier_id IS NULL
    )

    -- BR-003: Updated timestamp must not be earlier than order placement An order must have been placed before it can be updated
    OR updated_at < placed_at

    -- Monetary amounts must not be negative
    OR subtotal_amount < 0
    OR delivery_fee < 0
    OR discount_amount < 0
    OR total_amount < 0

    -- Validate the final order amount
    OR total_amount <> (
        subtotal_amount + delivery_fee - discount_amount
    )

    -- Validate order lifecycle sequence
    OR preparing_at < placed_at    -- An order cannot be prepared before it is placed
    OR picked_up_at < placed_at    -- An order cannot be picked up before it is placed
    OR delivered_at < placed_at    -- An order cannot be delivered before it is placed
    OR cancelled_at < placed_at    -- An order cannot be cancelled before it is placed  
    OR picked_up_at < preparing_at -- An order cannot be picked up before it is prepared
    OR delivered_at < picked_up_at -- An order cannot be delivered before it is picked up
    OR cancelled_at < placed_at    -- An order cannot be cancelled before it is placed
 
    -- Delivered orders must have a complete delivery lifecycle
    OR (
        order_status = 'Delivered'
        AND (
            preparing_at IS NULL
            OR picked_up_at IS NULL
            OR delivered_at IS NULL
        )
    )

    -- Cancelled orders must have a cancellation timestamp
    OR (
        order_status = 'Cancelled'
        AND cancelled_at IS NULL
    )

    -- An order cannot be both delivered and cancelled
    OR (
        delivered_at IS NOT NULL
        AND cancelled_at IS NOT NULL
    )

    -- Validate geographic coordinates
    OR delivery_latitude NOT BETWEEN -90 AND 90
    OR delivery_longitude NOT BETWEEN -180 AND 180