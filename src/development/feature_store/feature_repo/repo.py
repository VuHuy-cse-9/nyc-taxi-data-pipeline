from entities import pickup_zone, taxi_type
from feature_views import taxi_demand_forecast_service, taxi_zone_window_features

entities = [pickup_zone, taxi_type]
feature_views = [taxi_zone_window_features]
feature_services = [taxi_demand_forecast_service]
