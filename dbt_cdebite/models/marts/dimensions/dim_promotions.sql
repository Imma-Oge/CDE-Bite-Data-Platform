WITH campaigns AS (

    SELECT *
    FROM {{ ref('stg_google_sheets__marketing_campaigns_promos') }}

),

campaign_cities AS (

    SELECT *
    FROM {{ ref('int_marketing__campaign_cities') }}

),

geographical_coverage AS (

    SELECT
        campaign_promo_id,

        COUNT(DISTINCT applicable_city)
            AS applicable_city_count,

        COUNT(
            DISTINCT CASE
                WHEN is_recognized_city
                THEN applicable_city
            END
        ) AS recognized_city_count,

        LISTAGG(
            DISTINCT applicable_city,
            ', '
        ) WITHIN GROUP (
            ORDER BY applicable_city
        ) AS applicable_cities

    FROM campaign_cities

    GROUP BY campaign_promo_id

),

final AS (

    SELECT
        -- Dimension surrogate key
        MD5(campaigns.campaign_promo_id)
            AS promotion_key,

        -- Source business identifier
        campaigns.campaign_promo_id,

        -- Campaign descriptive attributes
        campaigns.promo_code,
        campaigns.campaign_name,

        -- Geographical targeting
        campaigns.target_city,

        UPPER(campaigns.target_city) = 'ALL'
            AS is_all_city_campaign,

        COALESCE(
            geographical_coverage.applicable_city_count,
            0
        ) AS applicable_city_count,

        COALESCE(
            geographical_coverage.recognized_city_count,
            0
        ) AS recognized_city_count,

        geographical_coverage.applicable_cities,

        -- Discount configuration
        campaigns.discount_type,
        campaigns.discount_value,
        campaigns.min_order_subtotal,

        -- Campaign validity period
        campaigns.start_date,
        campaigns.end_date,

        DATEDIFF(
            'day',
            campaigns.start_date,
            campaigns.end_date
        ) + 1 AS campaign_duration_days

    FROM campaigns

    LEFT JOIN geographical_coverage
        ON campaigns.campaign_promo_id
            = geographical_coverage.campaign_promo_id

)

SELECT *
FROM final