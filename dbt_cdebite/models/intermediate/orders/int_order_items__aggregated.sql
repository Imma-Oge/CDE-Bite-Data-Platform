WITH order_items AS (

    SELECT *
    FROM {{ ref('stg_supabase__order_items') }}

),

aggregated AS (

    SELECT
        order_id,

        COUNT(*) AS order_item_count,
        SUM(quantity) AS total_item_quantity,
        COUNT(DISTINCT item_name) AS distinct_item_count,
        COUNT(DISTINCT item_category) AS distinct_category_count,


        SUM(line_total) AS recorded_subtotal,
        SUM(quantity * unit_price) AS calculated_subtotal

    FROM order_items
    GROUP BY order_id

),

final AS (

    SELECT
        *,
       

        ROUND(
            calculated_subtotal / NULLIF(total_item_quantity, 0),
            2
        ) AS average_unit_price

    FROM aggregated

)

SELECT *
FROM final