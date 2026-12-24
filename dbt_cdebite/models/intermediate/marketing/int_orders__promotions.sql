WITH orders AS (

    SELECT
        order_id,
        restaurant_id,
        promo_code,
        subtotal_amount,
        discount_amount,
        placed_at

    FROM {{ ref('stg_supabase__orders') }}

),

restaurants AS (

    SELECT
        restaurant_id,
        city

    FROM {{ ref('stg_supabase__restaurants') }}

),

campaigns AS (

    SELECT *
    FROM {{ ref('stg_google_sheets__marketing_campaigns_promos') }}

),

campaign_cities AS (

    SELECT *
    FROM {{ ref('int_marketing__campaign_cities') }}

),

attributed AS (

    SELECT
        orders.order_id,
        orders.promo_code,
        orders.subtotal_amount,

        orders.discount_amount
            AS recorded_discount_amount,

        CAST(orders.placed_at AS DATE)
            AS order_date,

        restaurants.city AS order_city,

        campaigns.campaign_promo_id,
        campaigns.campaign_name,

        campaigns.target_city
            AS original_target_city,

        campaigns.discount_type,
        campaigns.discount_value,
        campaigns.min_order_subtotal,

        campaigns.start_date AS campaign_start_date,
        campaigns.end_date AS campaign_end_date,

        orders.promo_code IS NOT NULL
            AS has_promo_code,

        campaigns.campaign_promo_id IS NOT NULL
            AS has_matching_campaign,

        campaign_cities.campaign_promo_id IS NOT NULL
            AS is_geographically_eligible

    FROM orders

    LEFT JOIN restaurants
        ON orders.restaurant_id = restaurants.restaurant_id

    -- Preserve campaign attribution even for ineligible orders
    LEFT JOIN campaigns
        ON orders.promo_code = campaigns.promo_code

    -- Validate geographical eligibility without multiplying orders
    LEFT JOIN campaign_cities
        ON campaigns.campaign_promo_id
            = campaign_cities.campaign_promo_id
        AND restaurants.city
            = campaign_cities.applicable_city

),

eligibility AS (

    SELECT
        *,

        COALESCE(
            order_date BETWEEN
                campaign_start_date AND campaign_end_date,
            FALSE
        ) AS is_temporally_eligible,

        COALESCE(
            subtotal_amount >= min_order_subtotal,
            FALSE
        ) AS meets_minimum_subtotal,

        -- Calculate the configured discount independently
        -- of geographical, temporal and subtotal eligibility
        CASE
            WHEN discount_type = 'Percentage'
                THEN ROUND(
                    subtotal_amount * discount_value / 100,
                    2
                )

            WHEN discount_type = 'Fixed Amount'
                THEN discount_value

            ELSE NULL

        END AS configured_discount_amount

    FROM attributed

),

evaluated AS (

    SELECT
        *,

        has_matching_campaign
            AND is_geographically_eligible
            AND is_temporally_eligible
            AND meets_minimum_subtotal
            AS is_promotion_eligible

    FROM eligibility

),

discounts AS (

    SELECT
        *,

        CASE
            WHEN is_promotion_eligible
                THEN configured_discount_amount

            WHEN has_matching_campaign
                THEN 0

            ELSE NULL

        END AS expected_eligible_discount_amount

    FROM evaluated

),

final AS (

    SELECT
        *,

        -- Variance against campaign configuration
        ROUND(
            recorded_discount_amount
            - configured_discount_amount,
            2
        ) AS configured_discount_variance,

        -- Variance after applying eligibility rules
        ROUND(
            recorded_discount_amount
            - expected_eligible_discount_amount,
            2
        ) AS eligible_discount_variance,

        has_promo_code
            AND NOT has_matching_campaign
            AS has_unmatched_promo_code,

        COALESCE(
            ABS(
                recorded_discount_amount
                - configured_discount_amount
            ) > 0.01,
            FALSE
        ) AS has_configured_discount_mismatch,

        COALESCE(
            ABS(
                recorded_discount_amount
                - expected_eligible_discount_amount
            ) > 0.01,
            FALSE
        ) AS has_eligible_discount_mismatch,

        COALESCE(
            has_matching_campaign
            AND NOT is_promotion_eligible
            AND recorded_discount_amount > 0,
            FALSE
        ) AS has_discount_on_ineligible_order,

        COALESCE(
            NOT has_promo_code
            AND recorded_discount_amount > 0,
            FALSE
        ) AS has_discount_without_promo_code

    FROM discounts

)

SELECT *
FROM final