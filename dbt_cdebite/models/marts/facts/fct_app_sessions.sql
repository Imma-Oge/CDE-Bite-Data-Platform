WITH sessions AS (

    SELECT *
    FROM {{ ref('int_app_events__sessions') }}

),

users AS (

    SELECT
        user_id,
        user_key

    FROM {{ ref('dim_users') }}

),

restaurants AS (

    SELECT
        restaurant_id,
        restaurant_key

    FROM {{ ref('dim_restaurants') }}

),

orders AS (

    SELECT
        order_id,
        promotion_key,
        campaign_promo_id,
        order_date_key

    FROM {{ ref('fct_orders') }}

),

dates AS (

    SELECT
        date_key,
        full_date

    FROM {{ ref('dim_date') }}

),

final AS (

    SELECT
        -- Fact identifier
        sessions.session_id,

        -- Source business identifiers
        sessions.user_id,
        sessions.order_id,
        sessions.ordered_restaurant_id,
        orders.campaign_promo_id,

        -- Conformed dimension foreign keys
        users.user_key,
        restaurants.restaurant_key,
        orders.promotion_key,

        -- Role-playing date dimension keys
        start_dates.date_key
            AS session_start_date_key,

        end_dates.date_key
            AS session_end_date_key,

        orders.order_date_key,

        -- Session descriptive attributes
        sessions.city,
        sessions.device_platform,
        sessions.first_app_version,
        sessions.last_app_version,

        -- Session timestamps
        sessions.session_start_at,
        sessions.session_end_at,

        CAST(sessions.session_start_at AS DATE)
            AS session_start_date,

        CAST(sessions.session_end_at AS DATE)
            AS session_end_date,

        -- Additive session count
        1 AS session_count,

        -- Session activity metrics
        sessions.event_count,
        sessions.distinct_event_count,
        sessions.restaurants_viewed_count,

        -- Session identifier consistency
        sessions.distinct_user_count,
        sessions.distinct_order_count,
        sessions.distinct_city_count,
        sessions.distinct_platform_count,
        sessions.distinct_app_version_count,

        -- Funnel stage timestamps
        sessions.app_opened_at,
        sessions.restaurant_viewed_at,
        sessions.item_added_at,
        sessions.checkout_started_at,
        sessions.order_placed_at,

        -- Funnel stage event counts
        sessions.app_opened_count,
        sessions.restaurant_viewed_count,
        sessions.item_added_count,
        sessions.checkout_started_count,
        sessions.order_placed_count,

        -- Funnel stage indicators
        sessions.has_app_opened,
        sessions.has_restaurant_viewed,
        sessions.has_item_added,
        sessions.has_checkout_started,
        sessions.has_order_placed,
        sessions.has_complete_funnel,

        -- Additive complete funnel count
        CASE
            WHEN sessions.has_complete_funnel
                THEN 1
            ELSE 0
        END AS complete_funnel_count,

        -- Additive order placement session count
        CASE
            WHEN sessions.has_order_placed
                THEN 1
            ELSE 0
        END AS order_placed_session_count,

        -- Session and funnel duration metrics
        sessions.session_duration_minutes,
        sessions.time_to_restaurant_view_minutes,
        sessions.time_to_item_added_minutes,
        sessions.time_to_checkout_minutes,
        sessions.checkout_to_order_minutes,
        sessions.app_open_to_order_minutes,

        -- Checkout observations
        sessions.checkout_cart_value,
        sessions.checkout_item_count,
        sessions.checkout_promo_code,

        -- Order placement promotion
        sessions.order_promo_code,
        sessions.has_order_promo_code,

        -- Event ingestion reliability
        sessions.average_ingestion_latency_seconds,
        sessions.maximum_ingestion_latency_seconds,
        sessions.negative_latency_event_count,

        -- Session data quality indicators
        sessions.has_multiple_app_versions,
        sessions.has_out_of_sequence_events,
        sessions.has_session_identifier_conflict,
        sessions.has_promo_code_mismatch,

        -- Cross-source order relationship
        orders.order_id IS NOT NULL
            AS has_matching_order,

        sessions.order_id IS NOT NULL
            AND orders.order_id IS NULL
            AS has_unmatched_order

    FROM sessions

    LEFT JOIN users
        ON sessions.user_id = users.user_id

    LEFT JOIN restaurants
        ON sessions.ordered_restaurant_id
            = restaurants.restaurant_id

    LEFT JOIN orders
        ON sessions.order_id = orders.order_id

    LEFT JOIN dates AS start_dates
        ON CAST(sessions.session_start_at AS DATE)
            = start_dates.full_date

    LEFT JOIN dates AS end_dates
        ON CAST(sessions.session_end_at AS DATE)
            = end_dates.full_date

)

SELECT *
FROM final