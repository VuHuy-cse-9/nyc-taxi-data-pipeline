#!/usr/bin/env bash
set -eu

namespace=${1:-data-platform}
dump_dir=$(mktemp -d)
trap 'kubectl scale deployment/hive-metastore -n "$namespace" --replicas=1 >/dev/null; rm -rf "$dump_dir"' EXIT

dump_file="$dump_dir/metastore.dump"
docker exec --user postgres hive-metastore-db sh -c \
  'pg_dump --format=custom --no-owner --no-privileges -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
  > "$dump_file"
chmod 600 "$dump_file"

kubectl scale deployment/hive-metastore -n "$namespace" --replicas=0 >/dev/null
kubectl wait --for=delete pod -l app.kubernetes.io/name=hive-metastore \
  -n "$namespace" --timeout=120s
kubectl exec -i -n "$namespace" hive-metastore-postgres-0 -- sh -c \
  'pg_restore --clean --if-exists --no-owner --no-privileges -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
  < "$dump_file"
