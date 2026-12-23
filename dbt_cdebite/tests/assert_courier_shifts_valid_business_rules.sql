SELECT *
FROM {{ ref('stg_google_sheets__courier_shifts_incentives') }}
WHERE

    -- Shift end must be after shift start
    shift_end_ts <= shift_start_ts

    -- Base hourly rate must be positive
    OR base_hourly_rate <= 0

    -- Peak bonus cannot be negative
    OR peak_bonus_per_order < 0