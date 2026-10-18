CREATE TABLE IF NOT EXISTS team_a_monitoring_dashboard (
    report_month DATE NOT NULL,
    taxi_type TEXT NOT NULL,
    pickup_location_id INTEGER NOT NULL,
    total_trips BIGINT NOT NULL,
    total_revenue NUMERIC(18, 2) NOT NULL,
    average_revenue_per_trip NUMERIC(18, 2),
    average_trip_miles NUMERIC(12, 3),
    average_trip_duration_minutes NUMERIC(12, 2),
    total_tip_revenue NUMERIC(18, 2),
    PRIMARY KEY (report_month, taxi_type, pickup_location_id)
) PARTITION BY RANGE (report_month);

ALTER TABLE team_a_monitoring_dashboard
    ADD COLUMN IF NOT EXISTS average_trip_duration_minutes NUMERIC(12, 2),
    ADD COLUMN IF NOT EXISTS total_tip_revenue NUMERIC(18, 2);
