from feast.infra.offline_stores.contrib.trino_offline_store.trino_source import (
    TrinoSource,
)


# The JDBC sink creates PostgreSQL timestamp columns for the aggregate window bounds.
# Keep window_end as the event timestamp and expose epoch milliseconds separately.
taxi_zone_window_source = TrinoSource(
    name="taxi_zone_window_trino_source",
    query="""
        SELECT
            pulocationid,
            taxi_type,
            window_end AS event_timestamp,
            date_diff(
                'millisecond', TIMESTAMP '1970-01-01 00:00:00', window_end
            ) AS feature_timestamp_ms,
            demand_per_zone,
            fleet_composition_per_zone,
            netflow_in,
            netflow_out,
            trip_avg_speed_mph,
            trip_min_speed_mph,
            trip_max_speed_mph,
            trip_stddev_speed_mph,
            trip_percentile_25_speed_mph,
            trip_percentile_75_speed_mph,
            trip_median_speed_mph
        FROM datamart.public.online_feature
        WHERE pulocationid IS NOT NULL
          AND taxi_type IS NOT NULL
          AND window_end IS NOT NULL
          AND demand_per_zone IS NOT NULL
    """,
    timestamp_field="event_timestamp",
)
