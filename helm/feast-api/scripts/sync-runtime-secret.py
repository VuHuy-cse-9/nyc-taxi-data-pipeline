#!/usr/bin/env python3
"""Copy datamart credentials into Feast and Airflow runtime Secrets."""

import argparse
import base64
import json
import subprocess
from urllib.parse import quote


def run(command, *, input_text=None):
    return subprocess.run(
        command,
        input=input_text,
        capture_output=True,
        check=True,
        text=True,
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source-namespace", default="storage-ns")
    parser.add_argument("--source-secret", default="datamart-postgres-auth")
    parser.add_argument(
        "--target-namespaces", nargs="+", default=["feature-serving-ns", "orchestrator-ns"]
    )
    parser.add_argument(
        "--postgres-host",
        default="datamart-postgres.storage-ns.svc.cluster.local",
    )
    args = parser.parse_args()

    source = run(
        [
            "kubectl",
            "get",
            "secret",
            args.source_secret,
            "--namespace",
            args.source_namespace,
            "--output",
            "json",
        ]
    )
    encoded = json.loads(source.stdout)["data"]
    credentials = {
        key: base64.b64decode(encoded[key]).decode()
        for key in ("POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD")
    }
    registry_url = (
        f"postgresql://{quote(credentials['POSTGRES_USER'], safe='')}:{quote(credentials['POSTGRES_PASSWORD'], safe='')}@"
        f"{args.postgres_host}:5432/{quote(credentials['POSTGRES_DB'], safe='')}"
    )
    values = {
        "FEAST_REGISTRY_URL": registry_url,
        "DATAMART_DB": credentials["POSTGRES_DB"],
        "DATAMART_USER": credentials["POSTGRES_USER"],
        "DATAMART_PASSWORD": credentials["POSTGRES_PASSWORD"],
    }

    for namespace in args.target_namespaces:
        manifest = {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": "feast-runtime-credentials", "namespace": namespace},
            "type": "Opaque",
            "stringData": values,
        }
        run(["kubectl", "apply", "--filename", "-"], input_text=json.dumps(manifest))
        print(f"Updated feast-runtime-credentials in namespace {namespace}.")


if __name__ == "__main__":
    main()
