WITH users AS (

    SELECT *
    FROM {{ ref('stg_supabase__users') }}

),

final AS (

    SELECT
        -- Dimension surrogate key
        MD5(user_id) AS user_key,

        -- Source business key
        user_id,

        -- Customer descriptive attributes
        city,
        account_status,

        -- Customer acquisition attributes
        signup_at,

        CAST(signup_at AS DATE)
            AS signup_date,

        DATE_TRUNC('month', signup_at)::DATE
            AS signup_month,

        YEAR(signup_at)
            AS signup_year,

        -- Source record modification timestamp
        updated_at

    FROM users

)

SELECT *
FROM final