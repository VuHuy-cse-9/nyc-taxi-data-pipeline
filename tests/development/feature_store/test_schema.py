import importlib.util
from pathlib import Path

from pydantic import ValidationError
import pytest


SCHEMA_PATH = Path(__file__).resolve().parents[3] / "src/development/feature_store/schemas.py"
spec = importlib.util.spec_from_file_location("feature_store_schemas", SCHEMA_PATH)
schemas = importlib.util.module_from_spec(spec)
spec.loader.exec_module(schemas)


def test_feature_request_accepts_valid_values():
    request = schemas.FeatureRequest(pulocationid=42, event_timestamp="2025-01-01T00:00:00Z")
    assert request.pulocationid == 42
    assert request.event_timestamp.year == 2025


def test_feature_response_requires_feature_values():
    with pytest.raises(ValidationError):
        schemas.FeatureResponse(pulocationid=42, event_timestamp="2025-01-01T00:00:00Z")
