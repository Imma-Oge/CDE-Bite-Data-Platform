WITH campaigns AS (

    SELECT *
    FROM {{ ref('stg_google_sheets__marketing_campaigns_promos') }}

),

cities AS (

    -- Distinct cities represented in the restaurant network
    SELECT DISTINCT
        city

    FROM {{ ref('stg_supabase__restaurants') }}

    WHERE NULLIF(TRIM(city), '') IS NOT NULL

),

all_city_campaigns AS (

    -- Expand ALL campaigns into individual cities
    SELECT
        campaigns.campaign_promo_id,
        campaigns.promo_code,
        campaigns.campaign_name,

        campaigns.target_city AS original_target_city,

        cities.city AS applicable_city,

        campaigns.discount_type,
        campaigns.discount_value,
        campaigns.min_order_subtotal,
        campaigns.start_date,
        campaigns.end_date,

        TRUE AS is_all_city_campaign

    FROM campaigns

    CROSS JOIN cities

    WHERE UPPER(campaigns.target_city) = 'ALL'

),

specific_city_campaigns AS (

    -- Preserve campaigns targeting specific cities
    SELECT
        campaign_promo_id,
        promo_code,
        campaign_name,

        target_city AS original_target_city,
        target_city AS applicable_city,

        discount_type,
        discount_value,
        min_order_subtotal,
        start_date,
        end_date,

        FALSE AS is_all_city_campaign

    FROM campaigns

    WHERE UPPER(target_city) <> 'ALL'

),

combined AS (

    SELECT *
    FROM all_city_campaigns

    UNION ALL

    SELECT *
    FROM specific_city_campaigns

),

final AS (

    SELECT
        combined.*,

        cities.city IS NOT NULL
            AS is_recognized_city

    FROM combined

    LEFT JOIN cities
        ON combined.applicable_city = cities.city

)

SELECT *
FROM final