-- Compare validated Yellow, Green, and FHVHV data using their normalized schema.
WITH validated_trips AS (
    SELECT 'yellow_taxi' AS taxi_type, pickup_datetime, fare_amount,
           tip_amount, trip_miles, trip_duration_seconds
    FROM silver.nyc_taxi.validated_yellow_taxi
    UNION ALL
    SELECT 'green_taxi', pickup_datetime, fare_amount,
           tip_amount, trip_miles, trip_duration_seconds
    FROM silver.nyc_taxi.validated_green_taxi
    UNION ALL
    SELECT 'fhvhv', pickup_datetime, fare_amount,
           tip_amount, trip_miles, trip_duration_seconds
    FROM silver.nyc_taxi.validated_fhvhv
)
SELECT
    CAST(date_trunc('month', pickup_datetime) AS date) AS report_month,
    taxi_type,
    COUNT(*) AS total_trips,
    SUM(fare_amount) AS fare_revenue,
    SUM(tip_amount) AS tip_revenue,
    AVG(trip_miles) AS average_trip_miles,
    AVG(trip_duration_seconds) / 60.0 AS average_trip_duration_minutes
FROM validated_trips
WHERE pickup_datetime >= date_add('month', -12, current_timestamp)
GROUP BY 1, 2
ORDER BY report_month, taxi_type;
