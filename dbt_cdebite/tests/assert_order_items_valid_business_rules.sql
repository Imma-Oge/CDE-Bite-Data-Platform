SELECT *
FROM {{ ref('stg_supabase__order_items') }}
WHERE

    -- Quantity must be positive
    quantity <= 0

    -- Monetary amounts must not be negative
    OR unit_price < 0
    OR line_total < 0

    -- Validate the calculated line total
    OR line_total <> (quantity * unit_price)



    ---financial reconciliation test

    
