"""Kafka table definitions for the per-source clean streams."""

GREEN_SINK = """
CREATE TABLE clean_green_taxi_sink (
    id STRING NOT NULL, vendorid INT, passenger_count INT, trip_miles DOUBLE,
    ratecodeid INT, pulocationid INT, dolocationid INT, fare_amount DOUBLE,
    extra DOUBLE, mta_tax DOUBLE, tip_amount DOUBLE, tolls_amount DOUBLE,
    improvement_surcharge DOUBLE, total_amount DOUBLE,
    congestion_surcharge DOUBLE, cbd_congestion_fee DOUBLE,
    pickup_datetime TIMESTAMP(3), dropoff_datetime TIMESTAMP(3),
    store_and_fwd_flag BOOLEAN, trip_type STRING, payment_type STRING,
    airport_fee DOUBLE, taxi_type STRING, trip_duration INT,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka', 'topic' = 'clean.green_taxi',
    'properties.bootstrap.servers' = 'broker:29092',
    'key.format' = 'json',
    'value.format' = 'json', 'value.fields-include' = 'EXCEPT_KEY'
)
"""

YELLOW_SINK = """
CREATE TABLE clean_yellow_taxi_sink (
    id STRING NOT NULL, vendorid INT, passenger_count INT, trip_miles DOUBLE,
    ratecodeid INT, pulocationid INT, dolocationid INT, fare_amount DOUBLE,
    extra DOUBLE, mta_tax DOUBLE, tip_amount DOUBLE, tolls_amount DOUBLE,
    improvement_surcharge DOUBLE, total_amount DOUBLE,
    congestion_surcharge DOUBLE, cbd_congestion_fee DOUBLE,
    pickup_datetime TIMESTAMP(3), dropoff_datetime TIMESTAMP(3),
    store_and_fwd_flag BOOLEAN, trip_type STRING, payment_type STRING,
    airport_fee DOUBLE, taxi_type STRING, trip_duration INT,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka', 'topic' = 'clean.yellow_taxi',
    'properties.bootstrap.servers' = 'broker:29092',
    'key.format' = 'json',
    'value.format' = 'json', 'value.fields-include' = 'EXCEPT_KEY'
)
"""

FHVHV_SINK = """
CREATE TABLE clean_fhvhv_taxi_sink (
    id STRING NOT NULL, hvfhs_license_num STRING, dispatching_base_num STRING,
    originating_base_num STRING, pulocationid INT, dolocationid INT,
    trip_miles DOUBLE, trip_duration INT, fare_amount DOUBLE, tolls DOUBLE,
    bcf DOUBLE, sales_tax DOUBLE, congestion_surcharge DOUBLE,
    airport_fee DOUBLE, tips DOUBLE, driver_pay DOUBLE, cbd_congestion_fee DOUBLE,
    request_datetime TIMESTAMP(3), on_scene_datetime TIMESTAMP(3),
    pickup_datetime TIMESTAMP(3), dropoff_datetime TIMESTAMP(3),
    shared_request_flag BOOLEAN, shared_match_flag BOOLEAN,
    access_a_ride_flag BOOLEAN, wav_request_flag BOOLEAN,
    wav_match_flag BOOLEAN, taxi_type STRING,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka', 'topic' = 'clean.fhvhv_taxi',
    'properties.bootstrap.servers' = 'broker:29092',
    'key.format' = 'json',
    'value.format' = 'json', 'value.fields-include' = 'EXCEPT_KEY'
)
"""

GREEN_SOURCE = """
CREATE TABLE clean_green_taxi_source (
    id STRING NOT NULL, vendorid INT, passenger_count INT, trip_miles DOUBLE,
    ratecodeid INT, pulocationid INT, dolocationid INT, fare_amount DOUBLE,
    extra DOUBLE, mta_tax DOUBLE, tip_amount DOUBLE, tolls_amount DOUBLE,
    improvement_surcharge DOUBLE, total_amount DOUBLE,
    congestion_surcharge DOUBLE, cbd_congestion_fee DOUBLE,
    pickup_datetime TIMESTAMP(3), dropoff_datetime TIMESTAMP(3),
    store_and_fwd_flag BOOLEAN, trip_type STRING, payment_type STRING,
    airport_fee DOUBLE, taxi_type STRING, trip_duration INT,
    PRIMARY KEY (id) NOT ENFORCED,
    WATERMARK FOR pickup_datetime AS pickup_datetime - INTERVAL '1' SECOND
) WITH (
    'connector' = 'upsert-kafka', 'topic' = 'clean.green_taxi',
    'properties.bootstrap.servers' = 'broker:29092',
    'properties.group.id' = 'online-feature-green-consumer',
    'properties.auto.offset.reset' = 'earliest',
    'key.format' = 'json', 'value.format' = 'json',
    'scan.watermark.idle-timeout' = '5second'
)
"""

YELLOW_SOURCE = GREEN_SOURCE.replace(
    "clean_green_taxi_source", "clean_yellow_taxi_source"
).replace("clean.green_taxi", "clean.yellow_taxi").replace(
    "online-feature-green-consumer", "online-feature-yellow-consumer"
)

FHVHV_SOURCE = """
CREATE TABLE clean_fhvhv_taxi_source (
    id STRING NOT NULL, hvfhs_license_num STRING, dispatching_base_num STRING,
    originating_base_num STRING, pulocationid INT, dolocationid INT,
    trip_miles DOUBLE, trip_duration INT, fare_amount DOUBLE, tolls DOUBLE,
    bcf DOUBLE, sales_tax DOUBLE, congestion_surcharge DOUBLE,
    airport_fee DOUBLE, tips DOUBLE, driver_pay DOUBLE, cbd_congestion_fee DOUBLE,
    request_datetime TIMESTAMP(3), on_scene_datetime TIMESTAMP(3),
    pickup_datetime TIMESTAMP(3), dropoff_datetime TIMESTAMP(3),
    shared_request_flag BOOLEAN, shared_match_flag BOOLEAN,
    access_a_ride_flag BOOLEAN, wav_request_flag BOOLEAN,
    wav_match_flag BOOLEAN, taxi_type STRING,
    WATERMARK FOR pickup_datetime AS pickup_datetime - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka', 'topic' = 'clean.fhvhv_taxi',
    'properties.bootstrap.servers' = 'broker:29092',
    'properties.group.id' = 'online-feature-fhvhv-consumer',
    'properties.auto.offset.reset' = 'earliest',
    'key.format' = 'json', 'key.fields' = 'id', 'value.format' = 'json',
    'scan.watermark.idle-timeout' = '5second'
)
"""
