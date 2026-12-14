"""Register the PostgreSQL and MongoDB source connectors through nginx ingress."""

import json
import os
import time
import urllib.error
import urllib.request


connect_url = os.environ["DEBEZIUM_CONNECT_URL"].rstrip("/")
ingress_host = os.environ["DEBEZIUM_CONNECT_HOST"]
source_host = os.environ["K8S_SOURCE_DB_HOST"]


def request(path, method="GET", payload=None):
    data = None if payload is None else json.dumps(payload).encode()
    request = urllib.request.Request(
        f"{connect_url}{path}",
        data=data,
        method=method,
        headers={"Host": ingress_host, "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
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
    raise RuntimeError("Debezium Connect REST API did not become ready through nginx ingress")


def upsert(name, config):
    path = f"/connectors/{name}/config"
    try:
        request(path, "PUT", config)
        print(f"Updated connector {name}")
    except urllib.error.HTTPError as error:
        if error.code != 404:
            raise
        request("/connectors", "POST", {"name": name, "config": config})
        print(f"Created connector {name}")


wait_for_connect()

postgres = {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": source_host,
    "database.port": "10001",
    "database.user": os.environ["DATASOURCE1_USER"],
    "database.password": os.environ["DATASOURCE1_PASSWORD"],
    "database.dbname": os.environ["DATASOURCE1_DB"],
    "plugin.name": "pgoutput",
    "topic.prefix": "raw",
    "table.include.list": "public.green_taxi",
    "slot.name": "debezium_green_taxi",
    "publication.autocreate.mode": "filtered",
    "snapshot.mode": "initial",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "true",
    "value.converter.schemas.enable": "true",
}

mongodb = {
    "connector.class": "io.debezium.connector.mongodb.MongoDbConnector",
    "topic.prefix": "raw",
    "mongodb.connection.string": f"mongodb://{source_host}:27017/?replicaSet=rs0",
    "database.include.list": "datasource3",
    "collection.include.list": "datasource3.fhvhv_taxi",
    "snapshot.mode": "initial",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "true",
    "value.converter.schemas.enable": "true",
}

upsert("source-postgres-green-taxi", postgres)
upsert("source-mongodb-fhvhv-taxi", mongodb)
