#!/usr/bin/env bash
set -euo pipefail

JOBMANAGER_URL="http://flink-jobmanager:8081"

echo "Waiting for Flink JobManager..."
until curl --fail --silent "$JOBMANAGER_URL/overview" >/dev/null; do
    sleep 3
done

echo "Waiting for a registered TaskManager..."
until taskmanager_count=$(curl --fail --silent "$JOBMANAGER_URL/taskmanagers" | jq '.taskmanagers | length') \
    && [ "$taskmanager_count" -gt 0 ]; do
    sleep 3
done

active_job_count=$(curl --fail --silent "$JOBMANAGER_URL/jobs/overview" \
    | jq '[.jobs[] | select(.state != "FINISHED" and .state != "FAILED" and .state != "CANCELED")] | length')
if [ "$active_job_count" -gt 0 ]; then
    echo "Flink already has an active job; skipping submission."
    exit 0
fi

dependencies_zip=$(mktemp --suffix=.zip)
trap 'rm -f "$dependencies_zip"' EXIT
rm -f "$dependencies_zip"
cd /opt/stream-engine
zip -qr "$dependencies_zip" parsers preprocess schemas.py online_feat.py jar_paths.py

echo "Submitting the online pipeline job..."
flink run -d -m flink-jobmanager:8081 -py /opt/stream-engine/main.py --pyFiles "$dependencies_zip"
