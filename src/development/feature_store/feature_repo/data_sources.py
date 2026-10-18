from feast.infra.offline_stores.contrib.postgres_offline_store.postgres_source import (
    PostgreSQLSource,
)


# The JDBC sink appends aggregate windows to this table. Convert epoch milliseconds
# to a timestamp for Feast's point-in-time joins and discard malformed records.
taxi_zone_window_source = PostgreSQLSource(
    name="taxi_zone_window_postgres_source",
    query="""
        SELECT DISTINCT ON (pulocationid, taxi_type, window_end)
            pulocationid,
            taxi_type,
            to_timestamp(window_end / 1000.0) AS event_timestamp,
            window_end AS feature_timestamp_ms,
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
