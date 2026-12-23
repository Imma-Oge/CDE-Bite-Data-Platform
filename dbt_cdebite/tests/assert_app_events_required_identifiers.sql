SELECT *
FROM {{ ref('stg_clickstream__app_events') }}

WHERE

    -- Order placement events must have an order identifier
    (
        event_name = 'Order Placed'
        AND order_id IS NULL
    )

    -- Restaurant-related events must have a restaurant identifier
    OR (
        event_name IN (
            'Restaurant Viewed',
            'Item Added',
            'Checkout Started',
            'Order Placed'
        )
        AND restaurant_id IS NULL
    )