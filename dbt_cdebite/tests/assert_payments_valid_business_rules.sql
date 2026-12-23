SELECT *
FROM {{ ref('stg_supabase__payments') }}
WHERE

    -- Payment amount must be positive
    amount <= 0

    -- Attempt number must be positive
    OR attempt_number <= 0

    -- BR-004: Update cannot precede creation
    OR updated_at < created_at