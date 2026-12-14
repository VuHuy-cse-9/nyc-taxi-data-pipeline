from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]
import sys

sys.path.insert(0, str(ROOT / "src/offline_pipeline/batch_engine"))
from preprocess.path_utils import filter_data_path_by_month_year


def test_path_filter_selects_requested_month():
    paths = ["yellow/2025-01.parquet", "yellow/2025-02.parquet"]
    assert filter_data_path_by_month_year(paths, 2, 2025) == paths[1]


def test_path_filter_reports_missing_month():
    try:
        filter_data_path_by_month_year(["green/2025-01.parquet"], 2, 2025)
    except Exception as exc:
        assert "month 2 and year 2025" in str(exc)
    else:
        raise AssertionError("missing monthly path should raise")
