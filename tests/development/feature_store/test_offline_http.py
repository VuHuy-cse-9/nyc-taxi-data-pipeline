import importlib
import os
import sys
import unittest
from importlib.util import find_spec
from pathlib import Path
from unittest.mock import patch


@unittest.skipUnless(find_spec("feast"), "requires the Feast API runtime")
class OfflineHttpTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if find_spec("offline_http"):
            cls.api = importlib.import_module("offline_http")
        else:
            chart_files = Path(__file__).resolve().parents[3] / "helm/feast-api/files"
            with patch.object(sys, "path", [str(chart_files), *sys.path]):
                cls.api = importlib.import_module("offline_http")

    def request(self):
        return self.api.HistoricalFeaturesRequest.model_validate(
            {
                "features": ["taxi_zone_window_features:demand_per_zone"],
                "entities": [
                    {
                        "pulocationid": 43,
                        "taxi_type": "green_taxi",
                        "event_timestamp": "2025-11-07T16:20:10Z",
                    }
                ],
                "full_feature_names": True,
            }
        )

    def test_returns_utc_timestamps_and_null_missing_values(self):
        import pandas as pd

        rows = pd.DataFrame(
            {
                "event_timestamp": pd.to_datetime(["2025-11-07 16:20:10"]),
                "taxi_zone_window_features__demand_per_zone": [float("nan")],
            }
        )
        with (
            patch.dict(os.environ, {"FEAST_REPO_PATH": "/feature_repo"}),
            patch.object(self.api, "FeatureStore") as store,
        ):
            historical = store.return_value.get_historical_features
            historical.return_value.to_df.return_value = rows
            result = self.api.get_historical_features(self.request())

        store.assert_called_once_with(repo_path="/feature_repo")
        self.assertTrue(historical.call_args.kwargs["full_feature_names"])
        self.assertEqual(
            str(historical.call_args.kwargs["entity_df"]["event_timestamp"].dt.tz),
            "UTC",
        )
        self.assertEqual(
            result.model_dump(mode="json")["results"],
            [
                {
                    "event_timestamp": "2025-11-07T16:20:10Z",
                    "taxi_zone_window_features__demand_per_zone": None,
                }
            ],
        )

    def test_invalid_feature_returns_422(self):
        with (
            patch.dict(os.environ, {"FEAST_REPO_PATH": "/feature_repo"}),
            patch.object(self.api, "FeatureStore") as store,
        ):
            store.return_value.get_historical_features.side_effect = KeyError(
                "Feature missing not found in projection"
            )
            with self.assertRaises(self.api.HTTPException) as error:
                self.api.get_historical_features(self.request())

        self.assertEqual(error.exception.status_code, 422)


if __name__ == "__main__":
    unittest.main()
