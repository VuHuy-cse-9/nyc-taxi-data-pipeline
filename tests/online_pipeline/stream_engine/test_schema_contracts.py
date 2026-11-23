from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]


def test_stream_schema_defines_expected_output_fields():
    schema = (ROOT / "src/online_pipeline/stream_engine/schemas.py").read_text()
    for field in ("pickup_datetime", "dropoff_datetime", "trip_duration", "taxi_type"):
        assert field in schema
