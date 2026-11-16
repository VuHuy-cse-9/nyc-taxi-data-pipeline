import ast
from pathlib import Path


PATH = Path(__file__).resolve().parents[3] / "src/development/ride_forcaster_app/app.py"


def test_forecast_request_constraints_are_declared():
    tree = ast.parse(PATH.read_text())
    names = {node.name for node in tree.body if isinstance(node, ast.ClassDef)}
    assert {"ForecastRequest", "ForecastResponse"}.issubset(names)
