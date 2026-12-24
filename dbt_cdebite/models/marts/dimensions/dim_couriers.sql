WITH couriers AS (

    SELECT *
    FROM {{ ref('stg_supabase__couriers') }}

),

final AS (

    SELECT
        -- Dimension surrogate key
        MD5(courier_id) AS courier_key,

        -- Source business identifier
        courier_id,

        -- Geographical attributes
        city,

        -- Operational attributes
        vehicle_type,

        -- Courier registration attributes
        created_at,

        CAST(created_at AS DATE)
            AS registration_date,

        DATE_TRUNC('month', created_at)::DATE
            AS registration_month,

        YEAR(created_at)
            AS registration_year

    FROM couriers

)

SELECT *
FROM final