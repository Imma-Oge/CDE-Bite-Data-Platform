SELECT *
FROM {{ ref('stg_google_sheets__restaurant_commission_contracts') }}
WHERE

    -- Contract end cannot precede contract start
    effective_to < effective_from

    -- Commission percentage must be between 0 and 100
    OR commission_pct < 0
    OR commission_pct > 100

    -- Onboarding fees cannot be negative
    OR onboarding_fee < 0