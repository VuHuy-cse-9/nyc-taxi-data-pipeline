CREATE TABLE IF NOT EXISTS online_feature (
    pulocationid INTEGER NOT NULL,
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    demand_per_zone BIGINT NOT NULL,
    taxi_type TEXT NOT NULL,
    fleet_composition_per_zone BIGINT NOT NULL,
    netflow_in INTEGER NOT NULL,
    netflow_out INTEGER NOT NULL,
    trip_avg_speed_mph DOUBLE PRECISION,
    trip_min_speed_mph DOUBLE PRECISION,
    trip_max_speed_mph DOUBLE PRECISION,
    trip_stddev_speed_mph DOUBLE PRECISION,
    trip_percentile_25_speed_mph DOUBLE PRECISION,
    trip_percentile_75_speed_mph DOUBLE PRECISION,
    trip_median_speed_mph DOUBLE PRECISION
);
