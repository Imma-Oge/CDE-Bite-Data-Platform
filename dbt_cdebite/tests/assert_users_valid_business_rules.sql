SELECT *
FROM {{ ref('stg_supabase__users') }}
WHERE
    -- BR-006: Updated timestamp must not be earlier than signup
    updated_at < signup_at

    -- Validate basic email structure email must contain an '@' symbol and a domain with a period
    OR NOT REGEXP_LIKE(
        email,
        '[^@[:space:]]+@[^@[:space:]]+[.][^@[:space:]]+'
    )