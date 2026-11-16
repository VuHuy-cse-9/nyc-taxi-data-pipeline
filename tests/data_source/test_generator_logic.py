import ast
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


def _parse_generator(source_name):
    source = (ROOT / "src/data_source/generator" / source_name / "main.py").read_text()
    return ast.parse(source)


def test_all_generator_modules_parse():
    for source_name in ("datasource1", "datasource2", "datasource3"):
        assert isinstance(_parse_generator(source_name), ast.Module)


def test_generators_define_entrypoint():
    for source_name in ("datasource1", "datasource2", "datasource3"):
        functions = {
            node.name for node in _parse_generator(source_name).body
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        }
        assert "main" in functions


def test_cassandra_initializer_has_entrypoint():
    service = ROOT / "src/data_source/cassandra"
    assert (service / "Dockerfile").is_file()
    assert (service / "startup-script.sh").is_file()
