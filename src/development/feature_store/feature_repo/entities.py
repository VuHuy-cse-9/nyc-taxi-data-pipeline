from feast import Entity
from feast.value_type import ValueType

pickup_zone = Entity(
    name="pickup_zone",
    join_keys=["pulocationid"],
    value_type=ValueType.INT64,
)

taxi_type = Entity(name="taxi_type", join_keys=["taxi_type"], value_type=ValueType.STRING)
