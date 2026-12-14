import ast
from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]


def test_taxi_dags_parse():
    dags = ROOT / "src/offline_pipeline/orchestrator/dags"
    for filename in ("yellow_taxi_dag.py", "green_taxi_dag.py", "fhvhv_dag.py"):
        path = dags / filename
        assert isinstance(ast.parse(path.read_text()), ast.Module)
