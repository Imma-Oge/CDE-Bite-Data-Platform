WITH orders AS (

    SELECT *
    FROM {{ ref('int_orders__enriched') }}

),

users AS (

    SELECT
        user_key,
        user_id
    FROM {{ ref('dim_users') }}

),

restaurants AS (

    SELECT
        restaurant_key,
        restaurant_id
    FROM {{ ref('dim_restaurants') }}

),

couriers AS (

    SELECT
        courier_key,
        courier_id
    FROM {{ ref('dim_couriers') }}

),

promotions AS (

    SELECT
        promotion_key,
        campaign_promo_id
    FROM {{ ref('dim_promotions') }}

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
        orders.order_id,

        -- Dimension foreign keys
        users.user_key,
        restaurants.restaurant_key,
        couriers.courier_key,
        promotions.promotion_key,

        -- Role-playing date dimension keys
        order_dates.date_key
            AS order_date_key,

        delivery_dates.date_key
            AS delivery_date_key,

        cancellation_dates.date_key
            AS cancellation_date_key,

        -- Source identifiers retained for traceability
        orders.user_id,
        orders.restaurant_id,
        orders.courier_id,
        orders.campaign_promo_id,
        orders.contract_id,

        -- Order descriptive attributes
        orders.order_status,
        orders.promo_code,
        orders.order_city,
        orders.currency,

        -- Order dates and lifecycle timestamps
        orders.order_date,
        orders.delivery_date,
        orders.cancellation_date,
        orders.placed_at,
        orders.preparing_at,
        orders.picked_up_at,
        orders.delivered_at,
        orders.cancelled_at,
        orders.updated_at,

        -- Delivery location
        orders.delivery_latitude,
        orders.delivery_longitude,

        -- Additive order count
        1 AS order_count,

        -- Transactional financial measures
        orders.subtotal_amount,
        orders.delivery_fee,
        orders.discount_amount,
        orders.total_amount,

        -- Basket metrics
        orders.order_item_count,
        orders.total_item_quantity,
        orders.distinct_item_count,
        orders.distinct_category_count,
        orders.recorded_subtotal,
        orders.calculated_subtotal,
        orders.average_unit_price,
        orders.has_order_items,

        -- Order lifecycle metrics
        orders.time_to_preparation_minutes,
        orders.preparation_to_pickup_minutes,
        orders.pickup_to_delivery_minutes,
        orders.total_fulfilment_minutes,
        orders.time_to_cancellation_minutes,
        orders.is_delivered,
        orders.is_cancelled,

        -- Payment reliability metrics
        orders.payment_attempt_count,
        orders.successful_payment_count,
        orders.failed_payment_count,
        orders.payment_retry_count,
        orders.successful_payment_amount,
        orders.first_payment_attempt_at,
        orders.successful_payment_at,
        orders.has_payment_records,
        orders.has_successful_payment,
        orders.has_payment_retry,
        orders.has_failed_payment_attempt,

        -- Customer support and refund metrics
        orders.support_ticket_count,
        orders.approved_refund_count,
        orders.pending_refund_count,
        orders.full_refund_count,
        orders.partial_refund_count,
        orders.total_refund_amount,
        orders.approved_refund_amount,
        orders.pending_refund_amount,
        orders.refund_percentage,
        orders.first_support_ticket_at,
        orders.last_support_ticket_at,
        orders.has_support_ticket,
        orders.has_approved_refund,
        orders.has_pending_refund,

        -- Historical commission metrics
        orders.commission_pct,
        orders.commission_base_amount,
        orders.contract_effective_from,
        orders.contract_effective_to,
        orders.has_matching_contract,
        orders.is_commission_eligible,
        orders.estimated_commission_amount,
        orders.estimated_earned_commission_amount,

        -- Estimated courier compensation
        orders.courier_cost_reporting_month,
        orders.is_courier_cost_eligible,
        orders.has_courier_cost_allocation,
        orders.estimated_allocated_courier_base_cost,

        -- Estimated financial contribution
        orders.has_complete_contribution_components,
        orders.estimated_commission_contribution,

        -- GPS tracking and movement metrics
        orders.has_gps_tracking,
        orders.gps_courier_count,
        orders.gps_ping_count,
        orders.gps_segment_count,
        orders.first_gps_ping_at,
        orders.last_gps_ping_at,
        orders.gps_tracking_duration_minutes,
        orders.observed_distance_km,
        orders.average_ping_interval_seconds,
        orders.maximum_ping_interval_seconds,
        orders.average_reported_speed_kmh,
        orders.maximum_reported_speed_kmh,
        orders.average_calculated_speed_kmh,
        orders.maximum_calculated_speed_kmh,
        orders.average_gps_accuracy_metres,
        orders.average_transmission_latency_seconds,
        orders.maximum_transmission_latency_seconds,
        orders.minimum_battery_pct,
        orders.invalid_coordinate_count,
        orders.negative_latency_count,
        orders.zero_elapsed_time_count,
        orders.has_multiple_gps_couriers,
        orders.has_observed_movement_segments,

        -- Promotional eligibility and reconciliation
        orders.has_promo_code,
        orders.has_matching_campaign,
        orders.is_geographically_eligible,
        orders.is_temporally_eligible,
        orders.meets_minimum_subtotal,
        orders.is_promotion_eligible,
        orders.configured_discount_amount,
        orders.expected_eligible_discount_amount,
        orders.configured_discount_variance,
        orders.eligible_discount_variance,
        orders.has_unmatched_promo_code,
        orders.has_configured_discount_mismatch,
        orders.has_eligible_discount_mismatch,
        orders.has_discount_on_ineligible_order,
        orders.has_discount_without_promo_code,

        -- Data completeness indicators
        orders.has_missing_delivery_gps,
        orders.has_missing_delivery_cost

    FROM orders

    LEFT JOIN users
        ON orders.user_id = users.user_id

    LEFT JOIN restaurants
        ON orders.restaurant_id = restaurants.restaurant_id

    LEFT JOIN couriers
        ON orders.courier_id = couriers.courier_id

    LEFT JOIN promotions
        ON orders.campaign_promo_id
            = promotions.campaign_promo_id

    LEFT JOIN dates AS order_dates
        ON orders.order_date = order_dates.full_date

    LEFT JOIN dates AS delivery_dates
        ON orders.delivery_date = delivery_dates.full_date

    LEFT JOIN dates AS cancellation_dates
        ON orders.cancellation_date
            = cancellation_dates.full_date

)

SELECT *
FROM final