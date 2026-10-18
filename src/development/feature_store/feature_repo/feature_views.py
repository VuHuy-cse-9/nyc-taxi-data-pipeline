from feast import FeatureService, FeatureView, Field
from feast.types import Float64, Int32, Int64
from datetime import timedelta

from entities import pickup_zone, taxi_type
from data_sources import taxi_zone_window_source

taxi_zone_window_features = FeatureView(
    name="taxi_zone_window_features",
    entities=[pickup_zone, taxi_type],
    ttl=timedelta(days=365),
    schema=[
        Field(name="feature_timestamp_ms", dtype=Int64),
        Field(name="demand_per_zone", dtype=Int64),
        Field(name="fleet_composition_per_zone", dtype=Int64),
        Field(name="netflow_in", dtype=Int32),
        Field(name="netflow_out", dtype=Int32),
        Field(name="trip_avg_speed_mph", dtype=Float64),
        Field(name="trip_min_speed_mph", dtype=Float64),
        Field(name="trip_max_speed_mph", dtype=Float64),
        Field(name="trip_stddev_speed_mph", dtype=Float64),
        Field(name="trip_percentile_25_speed_mph", dtype=Float64),
        Field(name="trip_percentile_75_speed_mph", dtype=Float64),
        Field(name="trip_median_speed_mph", dtype=Float64),
    ],
    source=taxi_zone_window_source,
)

taxi_demand_forecast_service = FeatureService(
    name="taxi_demand_forecast_service", features=[taxi_zone_window_features]
)
