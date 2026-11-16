import ast
from pathlib import Path


PATH = Path(__file__).resolve().parents[3] / "src/development/dashboard/provision_dashboard.py"


def test_chart_params_preserves_dataset_and_visualization():
    tree = ast.parse(PATH.read_text())
    selected = ast.Module(body=[node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "chart_params"], type_ignores=[])
    namespace = {}
    exec(compile(ast.fix_missing_locations(selected), str(PATH), "exec"), namespace)
    result = namespace["chart_params"](17, "table", row_limit=10)
    assert result["datasource"] == "17__table"
    assert result["viz_type"] == "table"
    assert result["row_limit"] == 10


def test_metric_builds_sql_metric_definition():
    tree = ast.parse(PATH.read_text())
    selected = ast.Module(body=[node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "metric"], type_ignores=[])
    namespace = {}
    exec(compile(ast.fix_missing_locations(selected), str(PATH), "exec"), namespace)
    assert namespace["metric"]("Trips", sql="COUNT(*)") == {
        "expressionType": "SQL", "sqlExpression": "COUNT(*)", "label": "Trips"
    }
