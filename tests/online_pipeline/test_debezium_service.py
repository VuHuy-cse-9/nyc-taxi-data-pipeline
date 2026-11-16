from online_pipeline.debezium.render_config import expand


def test_expands_environment_placeholders(monkeypatch):
    monkeypatch.setenv("KAFKA_HOST", "broker")
    assert expand({"host": "${KAFKA_HOST}"}) == {"host": "broker"}
