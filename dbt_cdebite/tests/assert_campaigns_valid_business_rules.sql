SELECT *
FROM {{ ref('stg_google_sheets__marketing_campaigns_promos') }}
WHERE

    -- Campaign end cannot precede campaign start
    end_date < start_date

    -- Discount cannot be negative
    OR discount_value < 0

    -- Percentage discounts cannot exceed 100%
    OR (
        discount_type = 'Percentage'
        AND discount_value > 100
    )

    -- Minimum eligible subtotal cannot be negative
    OR min_order_subtotal < 0