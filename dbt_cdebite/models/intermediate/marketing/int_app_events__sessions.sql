WITH events AS (

    SELECT *
    FROM {{ ref('stg_clickstream__app_events') }}

),

session_events AS (

    SELECT
        *,

        DATEDIFF(
            'second',
            event_timestamp,
            ingested_at
        ) AS ingestion_latency_seconds

    FROM events

),

session_aggregates AS (

    SELECT
        session_id,

        -- Session identifiers
        MAX(user_id) AS user_id,
        MAX(order_id) AS order_id,
        MAX(city) AS city,
        MAX(device_platform) AS device_platform,

        -- Session boundaries
        MIN(event_timestamp) AS session_start_at,
        MAX(event_timestamp) AS session_end_at,

        COUNT(*) AS event_count,
        COUNT(DISTINCT event_name) AS distinct_event_count,

        -- Identifier consistency
        COUNT(DISTINCT user_id) AS distinct_user_count,
        COUNT(DISTINCT order_id) AS distinct_order_count,
        COUNT(DISTINCT city) AS distinct_city_count,

        COUNT(DISTINCT device_platform)
            AS distinct_platform_count,

        COUNT(DISTINCT app_version)
            AS distinct_app_version_count,

        -- Count only restaurants with recorded view events
        COUNT(
            DISTINCT CASE
                WHEN event_name = 'Restaurant Viewed'
                THEN restaurant_id
            END
        ) AS restaurants_viewed_count,

        -- First occurrence of each funnel stage
        MIN(
            CASE WHEN event_name = 'App Opened'
                THEN event_timestamp
            END
        ) AS app_opened_at,

        MIN(
            CASE WHEN event_name = 'Restaurant Viewed'
                THEN event_timestamp
            END
        ) AS restaurant_viewed_at,

        MIN(
            CASE WHEN event_name = 'Item Added'
                THEN event_timestamp
            END
        ) AS item_added_at,

        MIN(
            CASE WHEN event_name = 'Checkout Started'
                THEN event_timestamp
            END
        ) AS checkout_started_at,

        MIN(
            CASE WHEN event_name = 'Order Placed'
                THEN event_timestamp
            END
        ) AS order_placed_at,

        -- Funnel activity counts
        COUNT(
            CASE WHEN event_name = 'App Opened'
                THEN 1
            END
        ) AS app_opened_count,

        COUNT(
            CASE WHEN event_name = 'Restaurant Viewed'
                THEN 1
            END
        ) AS restaurant_viewed_count,

        COUNT(
            CASE WHEN event_name = 'Item Added'
                THEN 1
            END
        ) AS item_added_count,

        COUNT(
            CASE WHEN event_name = 'Checkout Started'
                THEN 1
            END
        ) AS checkout_started_count,

        COUNT(
            CASE WHEN event_name = 'Order Placed'
                THEN 1
            END
        ) AS order_placed_count,

        -- Event ingestion reliability
        ROUND(
            AVG(ingestion_latency_seconds),
            2
        ) AS average_ingestion_latency_seconds,

        MAX(ingestion_latency_seconds)
            AS maximum_ingestion_latency_seconds,

        COUNT(
            CASE WHEN ingestion_latency_seconds < 0
                THEN 1
            END
        ) AS negative_latency_event_count

    FROM session_events

    GROUP BY session_id

),

first_events AS (

    SELECT
        session_id,
        app_version AS first_app_version

    FROM session_events

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY session_id
        ORDER BY event_timestamp ASC, event_id ASC
    ) = 1

),

last_events AS (

    SELECT
        session_id,
        app_version AS last_app_version

    FROM session_events

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY session_id
        ORDER BY event_timestamp DESC, event_id DESC
    ) = 1

),

checkout_events AS (

    SELECT
        session_id,
        cart_value AS checkout_cart_value,
        item_count AS checkout_item_count,
        promo_code AS checkout_promo_code

    FROM session_events

    WHERE event_name = 'Checkout Started'

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY session_id
        ORDER BY event_timestamp DESC, event_id DESC
    ) = 1

),

order_events AS (

    SELECT
        session_id,
        restaurant_id AS ordered_restaurant_id,
        promo_code AS order_promo_code

    FROM session_events

    WHERE event_name = 'Order Placed'

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY session_id
        ORDER BY event_timestamp DESC, event_id DESC
    ) = 1

),

session_metrics AS (

    SELECT
        sessions.*,

        first_events.first_app_version,
        last_events.last_app_version,

        checkout_events.checkout_cart_value,
        checkout_events.checkout_item_count,
        checkout_events.checkout_promo_code,

        order_events.ordered_restaurant_id,
        order_events.order_promo_code,

        -- Session duration
        ROUND(
            DATEDIFF(
                'second',
                sessions.session_start_at,
                sessions.session_end_at
            ) / 60.0,
            2
        ) AS session_duration_minutes,

        -- Time between funnel stages
        ROUND(
            DATEDIFF(
                'second',
                sessions.app_opened_at,
                sessions.restaurant_viewed_at
            ) / 60.0,
            2
        ) AS time_to_restaurant_view_minutes,

        ROUND(
            DATEDIFF(
                'second',
                sessions.restaurant_viewed_at,
                sessions.item_added_at
            ) / 60.0,
            2
        ) AS time_to_item_added_minutes,

        ROUND(
            DATEDIFF(
                'second',
                sessions.item_added_at,
                sessions.checkout_started_at
            ) / 60.0,
            2
        ) AS time_to_checkout_minutes,

        ROUND(
            DATEDIFF(
                'second',
                sessions.checkout_started_at,
                sessions.order_placed_at
            ) / 60.0,
            2
        ) AS checkout_to_order_minutes,

        ROUND(
            DATEDIFF(
                'second',
                sessions.app_opened_at,
                sessions.order_placed_at
            ) / 60.0,
            2
        ) AS app_open_to_order_minutes,

        -- Funnel stage flags
        sessions.app_opened_count > 0
            AS has_app_opened,

        sessions.restaurant_viewed_count > 0
            AS has_restaurant_viewed,

        sessions.item_added_count > 0
            AS has_item_added,

        sessions.checkout_started_count > 0
            AS has_checkout_started,

        sessions.order_placed_count > 0
            AS has_order_placed,

        -- Application version consistency
        sessions.distinct_app_version_count > 1
            AS has_multiple_app_versions,

        -- Promotional activity
        order_events.order_promo_code IS NOT NULL
            AS has_order_promo_code

    FROM session_aggregates AS sessions

    LEFT JOIN first_events
        ON sessions.session_id = first_events.session_id

    LEFT JOIN last_events
        ON sessions.session_id = last_events.session_id

    LEFT JOIN checkout_events
        ON sessions.session_id = checkout_events.session_id

    LEFT JOIN order_events
        ON sessions.session_id = order_events.session_id

),

final AS (

    SELECT
        *,

        -- All expected funnel stages are present
        has_app_opened
            AND has_restaurant_viewed
            AND has_item_added
            AND has_checkout_started
            AND has_order_placed
            AS has_complete_funnel,

        -- Detect incorrect ordering among observed stages
        COALESCE(
            app_opened_at > restaurant_viewed_at
            OR app_opened_at > item_added_at
            OR app_opened_at > checkout_started_at
            OR app_opened_at > order_placed_at
            OR restaurant_viewed_at > item_added_at
            OR restaurant_viewed_at > checkout_started_at
            OR restaurant_viewed_at > order_placed_at
            OR item_added_at > checkout_started_at
            OR item_added_at > order_placed_at
            OR checkout_started_at > order_placed_at,
            FALSE
        ) AS has_out_of_sequence_events,

        -- Detect identifier inconsistencies
        distinct_user_count > 1
            OR distinct_order_count > 1
            OR distinct_city_count > 1
            OR distinct_platform_count > 1
            AS has_session_identifier_conflict,

        -- Compare promo codes at checkout and order placement
        CASE
            WHEN has_checkout_started
                AND has_order_placed
            THEN checkout_promo_code
                IS DISTINCT FROM order_promo_code
            ELSE NULL
        END AS has_promo_code_mismatch

    FROM session_metrics

)

SELECT *
FROM final