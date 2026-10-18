-- The same monthly taxi metrics used by the NYC Taxi Operations dashboard.
SELECT
    report_month,
    taxi_type,
    SUM(total_trips) AS total_trips,
    SUM(total_revenue) AS fare_revenue,
    SUM(total_tip_revenue) AS tip_revenue,
    SUM(total_revenue) / NULLIF(SUM(total_trips), 0) AS average_fare_per_trip,
    SUM(average_trip_miles * total_trips)
        / NULLIF(SUM(CASE WHEN average_trip_miles IS NOT NULL
                          THEN total_trips ELSE 0 END), 0) AS weighted_average_trip_miles,
    SUM(average_trip_duration_minutes * total_trips)
        / NULLIF(SUM(CASE WHEN average_trip_duration_minutes IS NOT NULL
                          THEN total_trips ELSE 0 END), 0) AS weighted_average_trip_duration_minutes
FROM datamart.public.team_a_monitoring_dashboard
GROUP BY report_month, taxi_type
ORDER BY report_month, taxi_type;
