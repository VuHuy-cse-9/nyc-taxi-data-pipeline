from feast.infra.offline_stores.contrib.postgres_offline_store.postgres_source import (
    PostgreSQLSource,
)


# The JDBC sink creates PostgreSQL timestamp columns for the aggregate window bounds.
# Keep window_end as the event timestamp and expose epoch milliseconds separately.
taxi_zone_window_source = PostgreSQLSource(
    name="taxi_zone_window_postgres_source",
    query="""
        SELECT DISTINCT ON (pulocationid, taxi_type, window_end)
            pulocationid,
            taxi_type,
            window_end AS event_timestamp,
            (extract(epoch FROM window_end) * 1000)::bigint AS feature_timestamp_ms,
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
        FROM public.online_feature
        WHERE pulocationid IS NOT NULL
          AND taxi_type IS NOT NULL
          AND window_end IS NOT NULL
          AND demand_per_zone IS NOT NULL
        ORDER BY pulocationid, taxi_type, window_end, ctid DESC
    """,
    timestamp_field="event_timestamp",
)
