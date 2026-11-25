"""Register the Kubernetes Kafka Connect JDBC sink for online taxi features."""

import json
import os
import time
import urllib.error
import urllib.request
from pathlib import Path

from render_config import expand


connect_url = os.environ["KAFKA_CONNECT_URL"].rstrip("/")
connect_host = os.environ["KAFKA_CONNECT_HOST"]
config_path = Path(__file__).with_name("postgresql_sink_k8s.json")
config = expand(json.loads(config_path.read_text(encoding="utf-8"))["config"])
connector_name = config["name"]


def request(path, method="GET", payload=None):
    data = None if payload is None else json.dumps(payload).encode()
    request_obj = urllib.request.Request(
        f"{connect_url}{path}",
        data=data,
        method=method,
        headers={"Host": connect_host, "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request_obj, timeout=10) as response:
        body = response.read()
        return response.status, json.loads(body) if body else None


def wait_for_connect():
    deadline = time.monotonic() + 300
    while time.monotonic() < deadline:
        try:
            request("/connectors")
            return
        except (OSError, urllib.error.URLError, urllib.error.HTTPError):
            time.sleep(5)
    raise RuntimeError("Kafka Connect REST API did not become ready through nginx")


wait_for_connect()

try:
    request(f"/connectors/{connector_name}/config", "PUT", config)
    print(f"Updated connector {connector_name}")
except urllib.error.HTTPError as error:
    if error.code != 404:
        raise
    request("/connectors", "POST", {"name": connector_name, "config": config})
    print(f"Created connector {connector_name}")

deadline = time.monotonic() + 300
while time.monotonic() < deadline:
    try:
        _, status = request(f"/connectors/{connector_name}/status")
    except urllib.error.HTTPError as error:
        if error.code == 404:
            time.sleep(5)
            continue
        raise
    connector_state = status["connector"]["state"]
    task_states = [task["state"] for task in status.get("tasks", [])]
    if connector_state == "RUNNING" and task_states and all(
        state == "RUNNING" for state in task_states
    ):
        print(f"Connector {connector_name} and all tasks are RUNNING")
        break
    if connector_state == "FAILED" or "FAILED" in task_states:
        raise RuntimeError(
            f"Connector failed; state={connector_state}, tasks={task_states}"
        )
    time.sleep(5)
else:
    raise RuntimeError(
        f"Timed out waiting for connector; state={connector_state}, tasks={task_states}"
    )
