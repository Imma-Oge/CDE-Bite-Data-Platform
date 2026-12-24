WITH orders AS (

    SELECT
        order_id,
        restaurant_id,
        order_status,
        subtotal_amount,
        placed_at

    FROM {{ ref('stg_supabase__orders') }}

),

contracts AS (

    SELECT
        contract_id,
        restaurant_id,
        commission_pct,
        effective_from,
        effective_to

    FROM {{ ref('stg_google_sheets__restaurant_commission_contracts') }}

),

matched AS (

    SELECT
        orders.order_id,
        contracts.contract_id,
        contracts.commission_pct,

        orders.subtotal_amount AS commission_base_amount,

        contracts.effective_from AS contract_effective_from,
        contracts.effective_to AS contract_effective_to,

        contracts.contract_id IS NOT NULL
            AS has_matching_contract,

        -- Provisional commission eligibility rule
        orders.order_status = 'Delivered'
            AS is_commission_eligible

    FROM orders

    LEFT JOIN contracts
        ON orders.restaurant_id = contracts.restaurant_id
        AND CAST(orders.placed_at AS DATE)
            BETWEEN contracts.effective_from
                AND contracts.effective_to

),

calculated AS (

    SELECT
        *,

        -- Estimated commission based on food subtotal
        ROUND(
            commission_base_amount * commission_pct / 100,
            2
        ) AS estimated_commission_amount

    FROM matched

),

final AS (

    SELECT
        *,

        -- Estimated commission for eligible orders
        CASE
            WHEN NOT has_matching_contract THEN NULL
            WHEN is_commission_eligible
                THEN estimated_commission_amount
            ELSE 0
        END AS estimated_earned_commission_amount

    FROM calculated

)

SELECT *
FROM final