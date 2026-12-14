from parsers.fhvhv_parsing import parse_data
from preprocess.fhvhv_preprocess import preprocess

from jobs.clean_topics import FHVHV_SINK
from jobs.common import create_table_environment, execute_sql, insert_table, select_sink_columns
from jobs.validation import valid_trips


def main():
    table_env = create_table_environment()
    columns = (
            "id", "hvfhs_license_num", "dispatching_base_num",
            "originating_base_num", "pulocationid", "dolocationid", "trip_miles",
            "trip_duration", "fare_amount", "tolls", "bcf", "sales_tax",
            "congestion_surcharge", "airport_fee", "tips", "driver_pay",
            "cbd_congestion_fee", "request_datetime", "on_scene_datetime",
            "pickup_datetime", "dropoff_datetime", "shared_request_flag",
            "shared_match_flag", "access_a_ride_flag", "wav_request_flag",
            "wav_match_flag", "taxi_type",
    )
    table = select_sink_columns(
        valid_trips(preprocess(parse_data(table_env)), require_locations=False), columns,
        string_columns=("taxi_type",),
    )
    execute_sql(table_env, FHVHV_SINK)
    insert_table(table_env, table, "clean_fhvhv_taxi_sink")


if __name__ == "__main__":
    main()
