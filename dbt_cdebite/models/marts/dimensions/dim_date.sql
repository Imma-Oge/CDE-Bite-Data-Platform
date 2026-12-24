WITH date_spine AS (

    SELECT
        DATEADD(
            'day',
            ROW_NUMBER() OVER (ORDER BY SEQ4()) - 1,
            '2020-01-01'::DATE
        )::DATE AS full_date

    FROM TABLE(GENERATOR(ROWCOUNT => 4018))

),

final AS (

    SELECT
        -- Dimension key
        TO_NUMBER(
            TO_CHAR(full_date, 'YYYYMMDD')
        ) AS date_key,

        full_date,

        -- Day attributes
        DAY(full_date) AS day_of_month,

        DAYOFWEEKISO(full_date) AS day_of_week,

        DAYNAME(full_date) AS day_name,

        DAYOFYEAR(full_date) AS day_of_year,

        -- Week attributes
        WEEKISO(full_date) AS week_of_year,

        YEAROFWEEKISO(full_date) AS iso_week_year,

        DATEADD(
            'day',
            1 - DAYOFWEEKISO(full_date),
            full_date
        )::DATE AS week_start_date,

        DATEADD(
            'day',
            7 - DAYOFWEEKISO(full_date),
            full_date
        )::DATE AS week_end_date,

        -- Month attributes
        MONTH(full_date) AS month_number,

        MONTHNAME(full_date) AS month_name,

        TO_CHAR(full_date, 'YYYY-MM') AS year_month,

        DATE_TRUNC(
            'month',
            full_date
        )::DATE AS month_start_date,

        LAST_DAY(full_date, 'month')
            AS month_end_date,

        -- Quarter attributes
        QUARTER(full_date) AS quarter_number,

        CONCAT(
            'Q',
            QUARTER(full_date)
        ) AS quarter_name,

        CONCAT(
            YEAR(full_date),
            '-Q',
            QUARTER(full_date)
        ) AS year_quarter,

        -- Year attributes
        YEAR(full_date) AS calendar_year,

        -- Calendar indicators
        DAYOFWEEKISO(full_date) IN (6, 7)
            AS is_weekend,

        DAYOFWEEKISO(full_date) BETWEEN 1 AND 5
            AS is_weekday,

        full_date = DATE_TRUNC('month', full_date)
            AS is_month_start,

        full_date = LAST_DAY(full_date, 'month')
            AS is_month_end

    FROM date_spine

)

SELECT *
FROM final