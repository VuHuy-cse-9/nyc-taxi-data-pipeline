-- FHVHV monthly operating summary from the preprocessed Delta dataset.
-- In this source, tips is the FHVHV tip field and fare_amount is the base fare.
SELECT
    CAST(date_trunc('month', pickup_datetime) AS date) AS report_month,
    COUNT(*) AS total_trips,
    SUM(fare_amount) AS fare_revenue,
    SUM(tips) AS tip_revenue,
    AVG(trip_miles) AS average_trip_miles,
    AVG(trip_duration_seconds) / 60.0 AS average_trip_duration_minutes
FROM dwh.nyc_taxi.fhv_taxi
WHERE pickup_datetime >= date_add('month', -12, current_timestamp)
GROUP BY 1
ORDER BY report_month;
