#!/usr/bin/env bash
set -Eeuo pipefail

# Creates retained single-branch Pipeline jobs per module Jenkinsfile.
# Configure main/dev Multibranch jobs with configure-multibranch-jobs.groovy.
# Required environment: JENKINS_URL, JENKINS_USER, JENKINS_API_TOKEN.
# Optional environment: JOB_FOLDER, JOB_PREFIX, GITHUB_CREDENTIALS_ID,
# HARBOR_CREDENTIALS_ID, HARBOR_REGISTRY, HARBOR_REGISTRY_URL, HARBOR_IMAGE,
# GITHUB_REPOSITORY, GITHUB_BRANCH, JENKINS_USER_ID, JENKINS_USER_TIMEZONE.

: "${JENKINS_URL:?Set JENKINS_URL, for example http://localhost:8081}"
: "${JENKINS_USER:?Set JENKINS_USER to your Jenkins username}"
: "${JENKINS_API_TOKEN:?Set JENKINS_API_TOKEN to your Jenkins API token}"

JOB_FOLDER="${JOB_FOLDER:-nyc-data-platform}"
JOB_PREFIX="${JOB_PREFIX:-}"
GITHUB_CREDENTIALS_ID="${GITHUB_CREDENTIALS_ID:-github-dataplatform-personal-access-token}"
HARBOR_CREDENTIALS_ID="${HARBOR_CREDENTIALS_ID:-nyc-data-platform-harbor-access-token}"
HARBOR_REGISTRY="${HARBOR_REGISTRY:-192.168.1.7:5000}"
HARBOR_REGISTRY_URL="${HARBOR_REGISTRY_URL:-http://${HARBOR_REGISTRY}}"
HARBOR_IMAGE="${HARBOR_IMAGE:-${HARBOR_REGISTRY}/nyc-data-platform}"
GITHUB_REPOSITORY="${GITHUB_REPOSITORY:-https://github.com/VuHuy-cse-9/nyc-taxi-data-pipeline.git}"
GITHUB_BRANCH="${GITHUB_BRANCH:-dev}"
JENKINS_USER_ID="${JENKINS_USER_ID:-$JENKINS_USER}"
JENKINS_USER_TIMEZONE="${JENKINS_USER_TIMEZONE:-Asia/Ho_Chi_Minh}"
JENKINS_URL="${JENKINS_URL%/}"

for value in "$JOB_FOLDER" "$GITHUB_BRANCH"; do
    if [[ ! "$value" =~ ^[A-Za-z0-9._/-]+$ ]]; then
        printf 'Unsupported characters in folder name or branch: %s\n' "$value" >&2
        exit 2
    fi
done
if [[ -n "$JOB_PREFIX" && ! "$JOB_PREFIX" =~ ^[A-Za-z0-9._-]+$ ]]; then
    printf 'Unsupported characters in job prefix: %s\n' "$JOB_PREFIX" >&2
    exit 2
fi
if ! python3 -c 'from zoneinfo import ZoneInfo; import sys; ZoneInfo(sys.argv[1])' "$JENKINS_USER_TIMEZONE" 2>/dev/null; then
    printf 'Unknown IANA timezone: %s\n' "$JENKINS_USER_TIMEZONE" >&2
    exit 2
fi

if ! command -v curl >/dev/null 2>&1; then
    echo 'curl is required.' >&2
    exit 2
fi
if ! command -v python3 >/dev/null 2>&1; then
    echo 'python3 is required to update Jenkins folder properties.' >&2
    exit 2
fi

declare -a PIPELINES=(
    'data-source-cassandra|src/data_source/cassandra/Jenkinsfile'
    'data-source-green-generator|src/data_source/generator/datasource1/Jenkinsfile'
    'data-source-yellow-generator|src/data_source/generator/datasource2/Jenkinsfile'
    'data-source-fhvhv-generator|src/data_source/generator/datasource3/Jenkinsfile'
    'development-dashboard|src/development/dashboard/Jenkinsfile'
    'development-feature-store|src/development/feature_store/Jenkinsfile'
    'development-ride-forecaster-api|src/development/ride_forcaster_app/Jenkinsfile'
    'offline-airflow-dag-sync|src/offline_pipeline/orchestrator/Jenkinsfile'
    'offline-batch-processor|src/offline_pipeline/batch_engine/Jenkinsfile'
    'offline-spark|src/offline_pipeline/batch_engine/spark/Jenkinsfile'
    'online-debezium-init|src/online_pipeline/debezium/Jenkinsfile'
    'online-flink-job-init|src/online_pipeline/stream_engine/Jenkinsfile'
)

WORK_DIR="$(mktemp -d)"
trap 'rm -rf "$WORK_DIR"' EXIT

AUTH_ARGS=(--user "$JENKINS_USER:$JENKINS_API_TOKEN")
CRUMB_HEADER=''
if CRUMB_HEADER="$(curl --silent --show-error --fail "${AUTH_ARGS[@]}" \
    "$JENKINS_URL/crumbIssuer/api/xml?xpath=concat(//crumbRequestField,%22:%22,//crumb)" 2>/dev/null)"; then
    :
else
    CRUMB_HEADER=''
fi

plugins_json="$(curl --globoff --silent --show-error "${AUTH_ARGS[@]}" \
    "$JENKINS_URL/pluginManager/api/json?tree=plugins[shortName,active]")"
folder_properties_active="$(python3 -c 'import json,sys; plugins=json.load(sys.stdin).get("plugins", []); print(str(any(p.get("shortName") == "folder-properties" and p.get("active") for p in plugins)).lower())' <<<"$plugins_json")"
if [[ "$folder_properties_active" != 'true' ]]; then
    cat >&2 <<'NOTICE'
The Jenkins Folder Properties plugin is required but is not installed.
Install it from Manage Jenkins > Plugins, restart Jenkins, then rerun this script.
NOTICE
    exit 1
fi

folder_status="$(curl --silent --show-error "${AUTH_ARGS[@]}" \
    --output /dev/null --write-out '%{http_code}' \
    "$JENKINS_URL/job/$JOB_FOLDER/api/json")"
if [[ "$folder_status" == '404' ]]; then
    folder_config="$WORK_DIR/folder.xml"
    cat >"$folder_config" <<'XML'
<?xml version='1.1' encoding='UTF-8'?>
<com.cloudbees.hudson.plugins.folder.Folder plugin="cloudbees-folder">
  <description>NYC Taxi data platform CI pipelines.</description>
  <properties/>
</com.cloudbees.hudson.plugins.folder.Folder>
XML
    folder_curl_args=(--silent --show-error --output "$WORK_DIR/folder-response" --write-out '%{http_code}'
        --request POST --header 'Content-Type: application/xml'
        --data-binary "@$folder_config")
    if [[ -n "$CRUMB_HEADER" ]]; then
        folder_curl_args+=(--header "$CRUMB_HEADER")
    fi
    folder_status="$(curl "${AUTH_ARGS[@]}" "${folder_curl_args[@]}" \
        "$JENKINS_URL/createItem?name=$JOB_FOLDER")"
    if [[ "$folder_status" != '200' && "$folder_status" != '201' && "$folder_status" != '302' ]]; then
        printf 'Failed to create folder %s (HTTP %s):\n' "$JOB_FOLDER" "$folder_status" >&2
        cat "$WORK_DIR/folder-response" >&2
        exit 1
    fi
    printf 'Created folder: %s\n' "$JOB_FOLDER"
elif [[ "$folder_status" == '200' ]]; then
    printf 'Folder exists: %s\n' "$JOB_FOLDER"
else
    printf 'Could not inspect folder %s (HTTP %s). Check Jenkins URL and API permissions.\n' "$JOB_FOLDER" "$folder_status" >&2
    exit 1
fi

# Keep these non-secret settings at the folder level so every pipeline can use env.*.
folder_config="$WORK_DIR/folder-config.xml"
curl --silent --show-error --fail "${AUTH_ARGS[@]}" \
    "$JENKINS_URL/job/$JOB_FOLDER/config.xml" >"$folder_config"
FOLDER_GITHUB_CREDENTIALS_ID="$GITHUB_CREDENTIALS_ID" \
FOLDER_GITHUB_BRANCH="$GITHUB_BRANCH" \
FOLDER_HARBOR_CREDENTIALS_ID="$HARBOR_CREDENTIALS_ID" \
FOLDER_HARBOR_REGISTRY_URL="$HARBOR_REGISTRY_URL" \
FOLDER_HARBOR_IMAGE="$HARBOR_IMAGE" \
python3 - "$folder_config" <<'PY'
import os
import sys
import xml.etree.ElementTree as ET

config_path = sys.argv[1]
tree = ET.parse(config_path)
root = tree.getroot()
properties = root.find("properties")
if properties is None:
    properties = ET.SubElement(root, "properties")

property_class = "com.mig82.folders.properties.FolderProperties"
for item in list(properties):
    if item.tag == property_class:
        properties.remove(item)

folder_properties = ET.SubElement(properties, property_class, {"plugin": "folder-properties"})
values = ET.SubElement(folder_properties, "properties")
settings = (
    ("GITHUB_CREDENTIALS_ID", os.environ["FOLDER_GITHUB_CREDENTIALS_ID"]),
    ("GITHUB_BRANCH", os.environ["FOLDER_GITHUB_BRANCH"]),
    ("HARBOR_CREDENTIALS_ID", os.environ["FOLDER_HARBOR_CREDENTIALS_ID"]),
    ("HARBOR_REGISTRY_URL", os.environ["FOLDER_HARBOR_REGISTRY_URL"]),
    ("HARBOR_IMAGE", os.environ["FOLDER_HARBOR_IMAGE"]),
)
for key, value in settings:
    item = ET.SubElement(values, "com.mig82.folders.properties.StringProperty")
    ET.SubElement(item, "key").text = key
    ET.SubElement(item, "value").text = value

ET.indent(tree, space="  ")
tree.write(config_path, encoding="UTF-8", xml_declaration=True)
PY

folder_curl_args=(--silent --show-error --output "$WORK_DIR/folder-config-response" --write-out '%{http_code}'
    --request POST --header 'Content-Type: application/xml'
    --data-binary "@$folder_config")
if [[ -n "$CRUMB_HEADER" ]]; then
    folder_curl_args+=(--header "$CRUMB_HEADER")
fi
folder_status="$(curl "${AUTH_ARGS[@]}" "${folder_curl_args[@]}" \
    "$JENKINS_URL/job/$JOB_FOLDER/config.xml")"
if [[ "$folder_status" != '200' ]]; then
    printf 'Failed to update properties for folder %s (HTTP %s):\n' "$JOB_FOLDER" "$folder_status" >&2
    cat "$WORK_DIR/folder-config-response" >&2
    exit 1
fi
printf 'Updated shared properties on folder: %s\n' "$JOB_FOLDER"

# Persist the Jenkins account's display timezone along with the folder setup.
TIMEZONE_USER_ID="$JENKINS_USER_ID" \
TIMEZONE_NAME="$JENKINS_USER_TIMEZONE" \
python3 - "$WORK_DIR/set-user-timezone.groovy" <<'PYTIMEZONE'
import json
import os
import sys
from pathlib import Path

user_id = json.dumps(os.environ["TIMEZONE_USER_ID"])
timezone = json.dumps(os.environ["TIMEZONE_NAME"])
script = "\n".join([
    f"def account = hudson.model.User.get({user_id})",
    "def property = account.getProperty(hudson.model.TimeZoneProperty.class)",
    "if (property == null) {",
    f"    property = new hudson.model.TimeZoneProperty({timezone})",
    "} else {",
    f"    property.setTimeZoneName({timezone})",
    "}",
    "account.addProperty(property)",
    'println("user=" + account.getId() + "; timezone=" + account.getProperty(hudson.model.TimeZoneProperty.class).getTimeZoneName())',
    "",
])
Path(sys.argv[1]).write_text(script)
PYTIMEZONE

timezone_curl_args=(--silent --show-error --output "$WORK_DIR/timezone-response" --write-out '%{http_code}'
    --data-urlencode "script@$WORK_DIR/set-user-timezone.groovy")
if [[ -n "$CRUMB_HEADER" ]]; then
    timezone_curl_args+=(--header "$CRUMB_HEADER")
fi
timezone_status="$(curl "${AUTH_ARGS[@]}" "${timezone_curl_args[@]}" "$JENKINS_URL/scriptText")"
if [[ "$timezone_status" != '200' ]] || ! python3 - "$WORK_DIR/timezone-response" "$JENKINS_USER_TIMEZONE" <<'PYVERIFY'
from pathlib import Path
import sys
sys.exit(0 if f"timezone={sys.argv[2]}" in Path(sys.argv[1]).read_text() else 1)
PYVERIFY
then
    printf 'Failed to set Jenkins user timezone to %s (HTTP %s):\n' "$JENKINS_USER_TIMEZONE" "$timezone_status" >&2
    cat "$WORK_DIR/timezone-response" >&2
    exit 1
fi
printf 'Set Jenkins user timezone for %s: %s\n' "$JENKINS_USER_ID" "$JENKINS_USER_TIMEZONE"

for pipeline in "${PIPELINES[@]}"; do
    job_suffix="${pipeline%%|*}"
    script_path="${pipeline#*|}"
    job_name="${JOB_PREFIX:+$JOB_PREFIX-}$job_suffix"
    job_url="$JENKINS_URL/job/$JOB_FOLDER/job/$job_name"

    status="$(curl --silent --show-error "${AUTH_ARGS[@]}" \
        --output /dev/null --write-out '%{http_code}' \
        "$job_url/api/json")"

    if [[ "$status" == '200' ]]; then
        existing_config="$WORK_DIR/existing-$job_name.xml"
        curl --silent --show-error --fail "${AUTH_ARGS[@]}" \
            "$job_url/config.xml" >"$existing_config"
        PIPELINE_BRANCH="$GITHUB_BRANCH" python3 - "$existing_config" <<'PYBRANCH'
import os
import sys
import xml.etree.ElementTree as ET

path = sys.argv[1]
tree = ET.parse(path)
root = tree.getroot()
branch = root.find("definition/scm/branches/hudson.plugins.git.BranchSpec/name")
if branch is None:
    raise SystemExit(f"Could not find SCM branch in {path}")
branch.text = f"*/{os.environ['PIPELINE_BRANCH']}"
ET.indent(tree, space="  ")
tree.write(path, encoding="UTF-8", xml_declaration=True)
PYBRANCH
        update_args=(--silent --show-error --output "$WORK_DIR/update-response" --write-out '%{http_code}'
            --request POST --header 'Content-Type: application/xml'
            --data-binary "@$existing_config")
        if [[ -n "$CRUMB_HEADER" ]]; then
            update_args+=(--header "$CRUMB_HEADER")
        fi
        update_status="$(curl "${AUTH_ARGS[@]}" "${update_args[@]}" \
            "$job_url/config.xml")"
        if [[ "$update_status" != '200' ]]; then
            printf 'Failed to update SCM branch for %s/%s (HTTP %s):\n' \
                "$JOB_FOLDER" "$job_name" "$update_status" >&2
            cat "$WORK_DIR/update-response" >&2
            exit 1
        fi
        printf 'Updated existing job branch to %s: %s/%s\n' \
            "$GITHUB_BRANCH" "$JOB_FOLDER" "$job_name"
        continue
    elif [[ "$status" != '404' ]]; then
        printf 'Could not inspect %s/%s (HTTP %s). Check Jenkins URL and API permissions.\n' "$JOB_FOLDER" "$job_name" "$status" >&2
        exit 1
    fi

    config_file="$WORK_DIR/config.xml"
    cat >"$config_file" <<XML
<?xml version='1.1' encoding='UTF-8'?>
<flow-definition plugin="workflow-job">
  <description>CI pipeline for ${job_suffix}.</description>
  <keepDependencies>false</keepDependencies>
  <properties>
    <org.jenkinsci.plugins.workflow.job.properties.PipelineTriggersJobProperty>
      <triggers>
        <com.cloudbees.jenkins.GitHubPushTrigger plugin="github">
          <spec></spec>
        </com.cloudbees.jenkins.GitHubPushTrigger>
      </triggers>
    </org.jenkinsci.plugins.workflow.job.properties.PipelineTriggersJobProperty>
  </properties>
  <definition class="org.jenkinsci.plugins.workflow.cps.CpsScmFlowDefinition" plugin="workflow-cps">
    <scm class="hudson.plugins.git.GitSCM" plugin="git">
      <configVersion>2</configVersion>
      <userRemoteConfigs>
        <hudson.plugins.git.UserRemoteConfig>
          <url>${GITHUB_REPOSITORY}</url>
          <credentialsId>${GITHUB_CREDENTIALS_ID}</credentialsId>
        </hudson.plugins.git.UserRemoteConfig>
      </userRemoteConfigs>
      <branches>
        <hudson.plugins.git.BranchSpec>
          <name>*/${GITHUB_BRANCH}</name>
        </hudson.plugins.git.BranchSpec>
      </branches>
      <doGenerateSubmoduleConfigurations>false</doGenerateSubmoduleConfigurations>
      <submoduleCfg class="empty-list"/>
      <extensions/>
    </scm>
    <scriptPath>${script_path}</scriptPath>
    <lightweight>true</lightweight>
  </definition>
  <disabled>false</disabled>
</flow-definition>
XML
    curl_args=(--silent --show-error --output "$WORK_DIR/response" --write-out '%{http_code}'
        --request POST --header 'Content-Type: application/xml'
        --data-binary "@$config_file")
    if [[ -n "$CRUMB_HEADER" ]]; then
        curl_args+=(--header "$CRUMB_HEADER")
    fi

    status="$(curl "${AUTH_ARGS[@]}" "${curl_args[@]}" \
        "$JENKINS_URL/job/$JOB_FOLDER/createItem?name=$job_name")"
    if [[ "$status" == '200' || "$status" == '201' || "$status" == '302' ]]; then
        printf 'Created with GitHub push trigger: %s/%s (Script Path: %s)\n' "$JOB_FOLDER" "$job_name" "$script_path"
    else
        printf 'Failed to create %s/%s (HTTP %s):\n' "$JOB_FOLDER" "$job_name" "$status" >&2
        cat "$WORK_DIR/response" >&2
        exit 1
    fi
done

cat <<'NOTICE'

The jobs are configured to respond to GitHub push events. Also configure a
GitHub repository webhook pointing to JENKINS_URL/github-webhook/ and ensure
the Jenkins GitHub plugin is installed. This script does not change GitHub
webhook settings.
NOTICE
