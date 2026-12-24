WITH orders AS (

    SELECT
        order_id,
        user_id,
        restaurant_id,
        courier_id,
        order_status,
        promo_code,
        subtotal_amount,
        delivery_fee,
        discount_amount,
        total_amount,
        delivery_latitude,
        delivery_longitude,
        placed_at,
        preparing_at,
        picked_up_at,
        delivered_at,
        cancelled_at,
        updated_at

    FROM {{ ref('stg_supabase__orders') }}

),

order_items AS (

    SELECT *
    FROM {{ ref('int_order_items__aggregated') }}

),

lifecycle AS (

    SELECT *
    FROM {{ ref('int_orders__lifecycle') }}

),

payments AS (

    SELECT *
    FROM {{ ref('int_payments__aggregated') }}

),

refunds AS (

    SELECT *
    FROM {{ ref('int_refunds__aggregated') }}

),

commissions AS (

    SELECT *
    FROM {{ ref('int_orders__commissions') }}

),

courier_costs AS (

    SELECT *
    FROM {{ ref('int_orders__courier_costs') }}

),

gps AS (

    SELECT *
    FROM {{ ref('int_driver_gps__aggregated') }}

),

promotions AS (

    SELECT *
    FROM {{ ref('int_orders__promotions') }}

),

enriched AS (

    SELECT
        orders.*,

        -- Reporting dates
        CAST(orders.placed_at AS DATE) AS order_date,
        CAST(orders.delivered_at AS DATE) AS delivery_date,
        CAST(orders.cancelled_at AS DATE) AS cancellation_date,

        -- Order item metrics
        order_items.order_item_count,
        order_items.total_item_quantity,
        order_items.distinct_item_count,
        order_items.distinct_category_count,
        order_items.recorded_subtotal,
        order_items.calculated_subtotal,
        order_items.average_unit_price,

        order_items.order_id IS NOT NULL
            AS has_order_items,

        -- Order lifecycle metrics
        lifecycle.time_to_preparation_minutes,
        lifecycle.preparation_to_pickup_minutes,
        lifecycle.pickup_to_delivery_minutes,
        lifecycle.total_fulfilment_minutes,
        lifecycle.time_to_cancellation_minutes,
        lifecycle.is_delivered,
        lifecycle.is_cancelled,

        -- Payment metrics
        payments.currency,

        COALESCE(payments.payment_attempt_count, 0)
            AS payment_attempt_count,

        COALESCE(payments.successful_payment_count, 0)
            AS successful_payment_count,

        COALESCE(payments.failed_payment_count, 0)
            AS failed_payment_count,

        COALESCE(payments.payment_retry_count, 0)
            AS payment_retry_count,

        COALESCE(payments.successful_payment_amount, 0)
            AS successful_payment_amount,

        payments.first_payment_attempt_at,
        payments.successful_payment_at,

        COALESCE(payments.has_successful_payment, FALSE)
            AS has_successful_payment,

        payments.order_id IS NOT NULL
            AS has_payment_records,

        -- Support and refund metrics
        COALESCE(refunds.support_ticket_count, 0)
            AS support_ticket_count,

        COALESCE(refunds.approved_refund_count, 0)
            AS approved_refund_count,

        COALESCE(refunds.pending_refund_count, 0)
            AS pending_refund_count,

        COALESCE(refunds.full_refund_count, 0)
            AS full_refund_count,

        COALESCE(refunds.partial_refund_count, 0)
            AS partial_refund_count,

        COALESCE(refunds.total_refund_amount, 0)
            AS total_refund_amount,

        COALESCE(refunds.approved_refund_amount, 0)
            AS approved_refund_amount,

        COALESCE(refunds.pending_refund_amount, 0)
            AS pending_refund_amount,

        COALESCE(refunds.refund_percentage, 0)
            AS refund_percentage,

        COALESCE(refunds.has_approved_refund, FALSE)
            AS has_approved_refund,

        COALESCE(refunds.has_pending_refund, FALSE)
            AS has_pending_refund,

        refunds.first_support_ticket_at,
        refunds.last_support_ticket_at,

        refunds.order_id IS NOT NULL
            AS has_support_ticket,

        -- Historical commission metrics
        commissions.contract_id,
        commissions.commission_pct,
        commissions.commission_base_amount,
        commissions.contract_effective_from,
        commissions.contract_effective_to,
        commissions.has_matching_contract,
        commissions.is_commission_eligible,
        commissions.estimated_commission_amount,
        commissions.estimated_earned_commission_amount,

        -- Estimated courier compensation
        courier_costs.reporting_month
            AS courier_cost_reporting_month,

        courier_costs.is_courier_cost_eligible,
        courier_costs.has_courier_cost_allocation,
        courier_costs.estimated_allocated_courier_base_cost,

        -- GPS tracking metrics
        gps.order_id IS NOT NULL
            AS has_gps_tracking,

        COALESCE(gps.gps_courier_count, 0)
            AS gps_courier_count,

        COALESCE(gps.gps_ping_count, 0)
            AS gps_ping_count,

        COALESCE(gps.gps_segment_count, 0)
            AS gps_segment_count,

        gps.first_gps_ping_at,
        gps.last_gps_ping_at,
        gps.gps_tracking_duration_minutes,
        gps.observed_distance_km,
        gps.average_ping_interval_seconds,
        gps.maximum_ping_interval_seconds,
        gps.average_reported_speed_kmh,
        gps.maximum_reported_speed_kmh,
        gps.average_calculated_speed_kmh,
        gps.maximum_calculated_speed_kmh,
        gps.average_gps_accuracy_metres,
        gps.average_transmission_latency_seconds,
        gps.maximum_transmission_latency_seconds,
        gps.minimum_battery_pct,

        COALESCE(gps.invalid_coordinate_count, 0)
            AS invalid_coordinate_count,

        COALESCE(gps.negative_latency_count, 0)
            AS negative_latency_count,

        COALESCE(gps.zero_elapsed_time_count, 0)
            AS zero_elapsed_time_count,

        COALESCE(gps.has_multiple_gps_couriers, FALSE)
            AS has_multiple_gps_couriers,

        COALESCE(gps.has_observed_movement_segments, FALSE)
            AS has_observed_movement_segments,

        -- Marketing and promotion metrics
        promotions.order_city,
        promotions.campaign_promo_id,
        promotions.campaign_name,
        promotions.original_target_city,
        promotions.discount_type,
        promotions.discount_value,
        promotions.min_order_subtotal,
        promotions.campaign_start_date,
        promotions.campaign_end_date,
        promotions.has_promo_code,
        promotions.has_matching_campaign,
        promotions.is_geographically_eligible,
        promotions.is_temporally_eligible,
        promotions.meets_minimum_subtotal,
        promotions.is_promotion_eligible,
        promotions.configured_discount_amount,
        promotions.expected_eligible_discount_amount,
        promotions.configured_discount_variance,
        promotions.eligible_discount_variance,
        promotions.has_unmatched_promo_code,
        promotions.has_configured_discount_mismatch,
        promotions.has_eligible_discount_mismatch,
        promotions.has_discount_on_ineligible_order,
        promotions.has_discount_without_promo_code

    FROM orders

    LEFT JOIN order_items
        ON orders.order_id = order_items.order_id

    LEFT JOIN lifecycle
        ON orders.order_id = lifecycle.order_id

    LEFT JOIN payments
        ON orders.order_id = payments.order_id

    LEFT JOIN refunds
        ON orders.order_id = refunds.order_id

    LEFT JOIN commissions
        ON orders.order_id = commissions.order_id

    LEFT JOIN courier_costs
        ON orders.order_id = courier_costs.order_id

    LEFT JOIN gps
        ON orders.order_id = gps.order_id

    LEFT JOIN promotions
        ON orders.order_id = promotions.order_id

),

final AS (

    SELECT
        *,

        -- Indicates whether the required components
        -- for estimated commission contribution are available
        COALESCE(
            is_delivered
            AND has_matching_contract
            AND has_courier_cost_allocation
            AND estimated_earned_commission_amount IS NOT NULL
            AND estimated_allocated_courier_base_cost IS NOT NULL,
            FALSE
        ) AS has_complete_contribution_components,

        -- Estimated commission contribution after
        -- allocated courier base compensation.
        -- This is NOT total platform profit.
        CASE
            WHEN is_delivered
                AND has_matching_contract
                AND has_courier_cost_allocation
            THEN ROUND(
                estimated_earned_commission_amount
                - estimated_allocated_courier_base_cost,
                6
            )
            ELSE NULL
        END AS estimated_commission_contribution,

        -- Payment retry indicator
        payment_retry_count > 0
            AS has_payment_retry,

        -- Failed payment attempt indicator
        failed_payment_count > 0
            AS has_failed_payment_attempt,

        -- Delivered order without GPS observations
        is_delivered
            AND NOT has_gps_tracking
            AS has_missing_delivery_gps,

        -- Delivered order without allocated courier costs
        is_delivered
            AND NOT has_courier_cost_allocation
            AS has_missing_delivery_cost

    FROM enriched

)

SELECT *
FROM final