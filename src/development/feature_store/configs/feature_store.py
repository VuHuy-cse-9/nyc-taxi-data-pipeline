import os
from pathlib import Path

from feast import FeatureStore


def get_feature_store() -> FeatureStore:
    """Initialize Feast from the configured repository directory."""
    repo_path = os.getenv(
        "FEAST_REPO_PATH",
        str(Path(__file__).resolve().parents[1] / "feature_repo"),
    )
    config_path = os.getenv(
        "FEAST_CONFIG_PATH", str(Path(repo_path) / "feature_store.dev.yaml")
    )
    return FeatureStore(repo_path=repo_path, fs_yaml_file=Path(config_path))
