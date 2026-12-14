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

dependencies_zip=$(mktemp --suffix=.zip)
trap 'rm -f "$dependencies_zip"' EXIT
rm -f "$dependencies_zip"
cd /opt/stream-engine
zip -qr "$dependencies_zip" parsers preprocess jobs schemas.py online_feat.py jar_paths.py

submit_job() {
    local job_name="$1"
    local script="$2"
    local job_is_active

    job_is_active=$(curl --fail --silent "$JOBMANAGER_URL/jobs/overview" \
        | jq --arg job_name "$job_name" \
            '[.jobs[] | select(.name == $job_name and .state != "FINISHED" and .state != "FAILED" and .state != "CANCELED")] | length')
    if [ "$job_is_active" -gt 0 ]; then
        echo "Flink job '$job_name' is already active; skipping it."
        return
    fi

    echo "Submitting Flink job '$job_name'..."
    flink run -d -m flink-jobmanager:8081 "-Dpipeline.name=$job_name" \
        -py "/opt/stream-engine/$script" --pyFiles "$dependencies_zip"
}

wait_for_running_job() {
    local job_name="$1"
    local attempt
    local job_state
    for attempt in $(seq 1 40); do
        job_state=$(curl --fail --silent "$JOBMANAGER_URL/jobs/overview" \
            | jq -r --arg job_name "$job_name" \
                '[.jobs[] | select(.name == $job_name)] | if length == 0 then "MISSING" else max_by(."start-time").state end')
        if [ "$job_state" = "RUNNING" ]; then
            echo "Flink job '$job_name' is running."
            return
        fi
        if [[ "$job_state" == "FAILED" || "$job_state" == "CANCELED" || "$job_state" == "FINISHED" ]]; then
            echo "Flink job '$job_name' reached terminal state '$job_state' before RUNNING." >&2
            return 1
        fi
        sleep 3
    done
    echo "Timed out waiting for Flink job '$job_name' to reach RUNNING." >&2
    return 1
}

submit_job "Preprocess FHVHV Taxi" "jobs/preprocess_fhvhv.py"
submit_job "Preprocess Green Taxi" "jobs/preprocess_green.py"
submit_job "Preprocess Yellow Taxi" "jobs/preprocess_yellow.py"
wait_for_running_job "Preprocess FHVHV Taxi"
wait_for_running_job "Preprocess Green Taxi"
wait_for_running_job "Preprocess Yellow Taxi"
submit_job "Online Taxi Features" "main.py"
