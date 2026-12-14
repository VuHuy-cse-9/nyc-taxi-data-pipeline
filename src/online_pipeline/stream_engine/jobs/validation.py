from pyflink.table.expressions import col


def valid_trips(table, require_locations=True):
    """Keep records with enough data for the clean stream's consumers.

    FHV and FHVHV source files can omit location ids and mileage. Preserve
    those records in the clean stream; the feature job filters out records
    without locations before it groups by zone.
    """
    valid = (
        col("id").is_not_null
        & col("pickup_datetime").is_not_null
        & col("dropoff_datetime").is_not_null
        & (col("trip_duration") > 0)
    )
    if require_locations:
        valid = valid & col("pulocationid").is_not_null & col("dolocationid").is_not_null

    return table.filter(valid & (col("trip_miles").is_null | (col("trip_miles") >= 0)))
