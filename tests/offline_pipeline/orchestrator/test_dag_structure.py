import ast
from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]


def test_taxi_dags_parse():
    dags = ROOT / "offline_pipeline/orchestrator/dags"
    for taxi in ("yellow", "green", "fhvhv"):
        path = dags / f"{taxi}_taxi_dag.py"
        assert isinstance(ast.parse(path.read_text()), ast.Module)
