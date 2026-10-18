CREATE SCHEMA IF NOT EXISTS silver.nyc_taxi
WITH (location = 's3://data-warehouse/nyc_taxi_dataset');

CREATE TABLE IF NOT EXISTS silver.nyc_taxi.validated_green_taxi (
    pickup_datetime TIMESTAMP,
    dropoff_datetime TIMESTAMP,
    trip_duration_seconds BIGINT,
    trip_miles DOUBLE,
    fare_amount DOUBLE,
    tip_amount DOUBLE,
    pulocationid INTEGER,
    dolocationid INTEGER
)
WITH (
    format = 'PARQUET',
    external_location = 's3://data-warehouse/nyc_taxi_dataset/validated_green_taxi/'
);

CREATE TABLE IF NOT EXISTS silver.nyc_taxi.validated_yellow_taxi (
    pickup_datetime TIMESTAMP,
    dropoff_datetime TIMESTAMP,
    trip_duration_seconds BIGINT,
    trip_miles DOUBLE,
    fare_amount DOUBLE,
    tip_amount DOUBLE,
    pulocationid INTEGER,
    dolocationid INTEGER
)
WITH (
    format = 'PARQUET',
    external_location = 's3://data-warehouse/nyc_taxi_dataset/validated_yellow_taxi/'
);

CREATE TABLE IF NOT EXISTS silver.nyc_taxi.validated_fhvhv (
    pickup_datetime TIMESTAMP,
    dropoff_datetime TIMESTAMP,
    trip_duration_seconds BIGINT,
    trip_miles DOUBLE,
    fare_amount DOUBLE,
    tip_amount DOUBLE,
    pulocationid INTEGER,
    dolocationid INTEGER
)
WITH (
    format = 'PARQUET',
    external_location = 's3://data-warehouse/nyc_taxi_dataset/validated_for_hire_vehicle/'
);
