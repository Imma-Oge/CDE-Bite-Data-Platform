SELECT *
FROM {{ ref('stg_clickstream__app_events') }}

WHERE
    -- Ingestion cannot precede event occurrence
    ingested_at < event_timestamp

    -- Cart value cannot be negative
    OR cart_value < 0

    -- Item count cannot be negative
    OR item_count < 0

    -- Event properties must be a JSON object
    OR TYPEOF(event_properties) <> 'OBJECT'