import os
from pathlib import Path

from feast import FeatureStore


def get_feature_store() -> FeatureStore:
    """Initialize Feast from the configured repository directory."""
    repo_path = os.getenv(
        "FEAST_REPO_PATH",
        str(Path(__file__).resolve().parents[1] / "feature_repo"),
    )
    return FeatureStore(repo_path=repo_path)
