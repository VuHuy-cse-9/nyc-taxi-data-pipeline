from parsers.green_taxi_parsing import parse_data
from preprocess.green_taxi_preprocess import preprocess

from jobs.clean_topics import GREEN_SINK
from jobs.common import create_table_environment, execute_sql, insert_table, select_sink_columns
from jobs.validation import valid_trips


def main():
    table_env = create_table_environment()
    columns = (
            "id", "vendorid", "passenger_count", "trip_miles", "ratecodeid",
            "pulocationid", "dolocationid", "fare_amount", "extra", "mta_tax",
            "tip_amount", "tolls_amount", "improvement_surcharge", "total_amount",
            "congestion_surcharge", "cbd_congestion_fee", "pickup_datetime",
            "dropoff_datetime", "store_and_fwd_flag", "trip_type", "payment_type",
            "airport_fee", "taxi_type", "trip_duration",
    )
    table = select_sink_columns(
        valid_trips(preprocess(parse_data(table_env))), columns,
        integer_columns=("trip_duration",),
        string_columns=("taxi_type",),
    )
    execute_sql(table_env, GREEN_SINK)
    insert_table(table_env, table, "clean_green_taxi_sink")


if __name__ == "__main__":
    main()
