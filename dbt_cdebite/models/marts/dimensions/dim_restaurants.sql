WITH restaurants AS (

    SELECT *
    FROM {{ ref('stg_supabase__restaurants') }}

),

final AS (

    SELECT
        -- Dimension surrogate key
        MD5(restaurant_id) AS restaurant_key,

        -- Source business identifier
        restaurant_id,

        -- Restaurant descriptive attributes
        restaurant_name,
        restaurant_number,
        cuisine_type,

        -- Geographical attributes
        street_address,
        city,
        latitude,
        longitude,

        -- Operational attributes
        avg_prep_time_mins,
        is_active,

        CASE
            WHEN is_active THEN 'Active'
            WHEN NOT is_active THEN 'Inactive'
            ELSE 'Unknown'
        END AS restaurant_status,

        -- Restaurant registration attributes
        created_at,

        CAST(created_at AS DATE)
            AS registration_date,

        DATE_TRUNC('month', created_at)::DATE
            AS registration_month,

        YEAR(created_at)
            AS registration_year,

        -- Latest source modification timestamp
        updated_at

    FROM restaurants

)

SELECT *
FROM final