-- Top 20 pickup zones for the most recent report month in the dashboard mart.
WITH latest_month AS (
    SELECT MAX(report_month) AS report_month
    FROM datamart.public.team_a_monitoring_dashboard
)
SELECT
    report_month,
    taxi_type,
    pickup_location_id,
    SUM(total_trips) AS total_trips,
    SUM(total_revenue) AS fare_revenue,
    SUM(total_tip_revenue) AS tip_revenue
FROM datamart.public.team_a_monitoring_dashboard
WHERE report_month = (SELECT report_month FROM latest_month)
GROUP BY report_month, taxi_type, pickup_location_id
ORDER BY total_trips DESC
LIMIT 20;
