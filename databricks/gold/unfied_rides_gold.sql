CREATE OR REFRESH LIVE TABLE gold.unified_trips_gold
TBLPROPERTIES (
  "quality" = "gold",
  "layer" = "gold"
)
COMMENT "Gold layer materialized analytics table combining unified rides with all standardized dimensions for Power BI reporting"
AS (
SELECT 
    -- 1. Base Fact Columns (from unified_rides)
    r.ride_id,
    r.confirmation_number,
    r.passenger_id,
    r.driver_id,
    r.vehicle_id,
    r.pickup_location_id,
    r.dropoff_location_id,
    r.vehicle_type_id,
    r.vehicle_make_id,
    r.payment_method_id,
    r.ride_status_id,
    r.pickup_city_id,
    r.dropoff_city_id,
    r.cancellation_reason_id,
    r.passenger_name,
    r.passenger_email,
    r.passenger_phone,
    r.driver_name,
    r.driver_rating,
    r.driver_phone,
    r.driver_license,
    r.vehicle_model,
    r.vehicle_color,
    r.license_plate,
    r.pickup_address,
    r.pickup_latitude,
    r.pickup_longitude,
    r.dropoff_address,
    r.dropoff_latitude,
    r.dropoff_longitude,
    r.distance_miles,
    r.duration_minutes,
    r.booking_timestamp,
    r.pickup_timestamp,
    r.dropoff_timestamp,
    r.base_fare,
    r.distance_fare,
    r.time_fare,
    r.surge_multiplier,
    r.subtotal,
    r.tip_amount,
    r.total_fare,
    r.rating,
    r.tip_added,
    r.dropoff_date_key,

    -- 2. Dimensions
    cr.cancellation_reason,

    -- Pickup City Dimensions
    pc.city AS pickup_city,
    pc.state AS pickup_state,
    pc.region AS pickup_region,

    -- Dropoff City Dimensions
    dc.city AS dropoff_city,
    dc.state AS dropoff_state,
    dc.region AS dropoff_region,

    -- Date Dimension
    d.full_date AS dropoff_full_date,
    d.day AS dropoff_day,
    d.month AS dropoff_month,
    d.year AS dropoff_year,
    d.quarter AS dropoff_quarter,
    d.day_of_week AS dropoff_day_of_week,
    d.day_name AS dropoff_day_name,
    d.month_name AS dropoff_month_name,
    d.is_weekend As dropoff_is_weekend,

    -- Payment Methods
    pm.payment_method,
    pm.is_card,
    pm.requires_auth,

    -- Vehicle Makes
    vm.vehicle_make,

    -- Vehicle Types
    vt.vehicle_type,
    vt.description AS vehicle_type_description,
    vt.base_rate,
    vt.per_mile,
    vt.per_minute,

    -- Ride Statuses
    rs.ride_status,
    rs.is_completed

FROM uber_lakehouse.silver.unified_rides r
LEFT JOIN uber_lakehouse.silver.cancellation_reasons cr 
    ON r.cancellation_reason_id = cr.cancellation_reason_id
LEFT JOIN uber_lakehouse.silver.cities pc 
    ON r.pickup_city_id = pc.city_id
LEFT JOIN uber_lakehouse.silver.cities dc 
    ON r.dropoff_city_id = dc.city_id
LEFT JOIN uber_lakehouse.silver.date d 
    ON r.dropoff_date_key = d.date_id
LEFT JOIN uber_lakehouse.silver.payment_methods pm 
    ON r.payment_method_id = pm.payment_method_id
LEFT JOIN uber_lakehouse.silver.vehicle_makes vm 
    ON r.vehicle_make_id = vm.vehicle_make_id
LEFT JOIN uber_lakehouse.silver.vehicle_types vt 
    ON r.vehicle_type_id = vt.vehicle_type_id
LEFT JOIN uber_lakehouse.silver.ride_statuses rs 
    ON r.ride_status_id = rs.ride_status_id
);