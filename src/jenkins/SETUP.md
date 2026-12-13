# Jenkins Setup

This repository uses a Multibranch Pipeline job per module pipeline so Jenkins
builds both `main` and `dev` from the module-specific `Jenkinsfile` paths listed
in `create-pipelines.sh`. Existing single-branch jobs are retained for build
history.

## Requirements

- Jenkins 2.555.3 or newer, running on Java 21 or newer.
- The **Folder Properties** plugin, installed and active. Pipeline files call
  `withFolderProperties()` to load shared values from their parent folder.
- The **Git**, **GitHub**, **Pipeline**, **Docker Pipeline**, and **SSH Build
  Agents** plugins.
- The **GitHub Branch Source** and **Pipeline: Multibranch** plugins for branch
  discovery.
- A Jenkins SSH agent configured with the `build-agent-group` label. The provided
  agent image includes Git, Python 3.11, `uv`, and Docker CLI.

Install Folder Properties from **Manage Jenkins → Plugins → Available plugins**
and restart Jenkins if requested. The plugin is required when creating jobs and
running their Jenkinsfiles; `create-pipelines.sh` checks that it is active before
making changes. The plugin's minimum Jenkins version is 2.555.3.

## Docker build agent

The Jenkins controller uses the official `jenkins/jenkins:2.590` image and
does not have Docker installed or access to the host Docker socket. Build and
test stages run on a separate SSH agent built from `src/jenkins/agent/Dockerfile`,
based on the official `jenkins/ssh-agent` image. That image contains Docker CLI
and `uv`; its Docker CLI uses the host daemon through the socket mounted only in
the agent container. `uv` manages Python 3.11 for project environments.

The Compose file stores controller state in the host directory
`assets/volumes/jenkins_home`, mounted at `/var/jenkins_home`. Jenkins runs as
UID 1000 in the container, so make the directory writable by UID/GID 1000:

```bash
sudo mkdir -p assets/volumes/jenkins_home
sudo chown -R 1000:1000 assets/volumes/jenkins_home
sudo chmod -R u+rwX assets/volumes/jenkins_home
```

The SSH agent stores host keys in `assets/volumes/jenkins_agent_host_keys`, so
rebuilding the agent preserves the SSH host key trusted by Jenkins.

When moving from an existing Docker volume, copy its contents into this folder
before replacing the container. Keep the source volume as a backup until the
bind-mounted controller is confirmed to contain the expected settings and jobs.

Create an SSH key pair for Jenkins to connect to the agent. Keep the private
key out of the repository:

```bash
ssh-keygen -t ed25519 -N '' -f "$HOME/.ssh/jenkins_agent_key"
```

In Jenkins Credentials, add a **SSH Username with private key** credential:

- ID: `jenkins`
- Username: `jenkins`
- Private key: contents of `~/.ssh/jenkins_agent_key`

The agent mounts the public key file read-only and loads its contents into
`JENKINS_AGENT_SSH_PUBKEY` at startup. Set the host path and Docker socket group
ID, then start the stack:

```bash
export JENKINS_AGENT_SSH_PUBKEY_FILE="$HOME/.ssh/jenkins_agent_key.pub"
export DOCKER_GID="$(stat -c '%g' /var/run/docker.sock)"
docker compose --project-directory . -f local/docker-compose.jenkins.yaml up -d --build
```

The agent provides `localhost:5000` for Harbor login by forwarding that port to
the Docker host, where Harbor publishes its HTTP endpoint. Builds use the host
Docker daemon through the mounted socket, so image pushes to `localhost:5000`
reach the same Harbor instance.

At startup the agent adds the `jenkins` account to the group that owns the
mounted Docker socket, allowing SSH-launched builds to use the socket.

The public key path can also be set in the repository-root `.env` file. Keep
the private key out of the repository; add its matching private key to the
Jenkins credential listed above.

The Compose file starts the SSH agent, but Jenkins does not automatically
register it as a node. In Jenkins, create a **Permanent Agent** named
`build-agent` with:

- Remote root directory: `/home/jenkins/agent`
- Labels: `build-agent-group`
- Launch method: **Launch agents via SSH**
- Host: `jenkins-agent` (the Compose service name)
- Credentials: `jenkins`
- Host key verification: configure a strategy appropriate for your network and
  trust the agent host key

The agent does not need a host-published SSH port because the controller
connects over the Compose network. All module Jenkinsfiles request the
`build-agent-group` label configured on this node. The node must be online for
those pipelines to run.

## Jenkins credentials

Create these credentials in Jenkins before running the setup script:

| Credential ID | Jenkins kind | Contents |
| --- | --- | --- |
| `github-dataplatform-personal-access-token` | Username with password | GitHub username and a PAT with repository read access |
| `nyc-data-platform-harbor-access-token` | Username with password | Harbor robot account and robot secret with push access to the `nyc-data-platform` project |

The PAT and Harbor robot secret belong in Jenkins Credentials, not in folder
properties, this repository, or the setup script. The folder properties contain
only credential IDs, which tell Jenkins which stored credentials to use.

## Create the folder properties and pipeline jobs

The `nyc-data-platform` folder contains the existing single-branch jobs and
branch-aware jobs named `<pipeline>-branches`. Each branch-aware job discovers
only `main` and `dev`. Jenkins sets `BRANCH_NAME` for each branch job, which the
Jenkinsfiles use for checkout and branch-specific CD. The Feast API CD stage is
enabled only on the Multibranch `dev` job; the retained single-branch job can
build and publish versioned images but cannot deploy. Flink CD remains gated to
`main`. The feature-store `dev` branch also publishes the shared `dev` image
tag used by both the Feast API and Airflow materializer; versioned CI tags
remain available for traceability.
Jenkins creates a branch job only when that branch contains the configured
module Jenkinsfile. At present, `main` has the older repository layout and no
module Jenkinsfiles, so only `dev` branch jobs are created until those pipeline
files are added to `main`.

The `offline-airflow-dag-sync` single-branch job is also registered by
`create-pipelines.sh`. It runs its agent in the `airflow` namespace to mount
the DAG PVC. Its controller scheduling RoleBinding and restricted agent
service account are defined in `helm/jenkins/deployer-rbac.yaml`; apply that
manifest after the `airflow` namespace exists.

After running `create-pipelines.sh`, open **Manage Jenkins → Script Console**,
paste the contents of `src/jenkins/configure-multibranch-jobs.groovy`, and run
it. This creates or updates the `*-branches` jobs and scans every five minutes.
Keep the GitHub PAT credential ID in that script aligned with the credential
configured in Jenkins.

The default folder properties are:

| Property | Default value |
| --- | --- |
| `GITHUB_CREDENTIALS_ID` | `github-dataplatform-personal-access-token` |
| `GITHUB_BRANCH` | `dev` (used by the retained single-branch jobs) |
| `HARBOR_CREDENTIALS_ID` | `nyc-data-platform-harbor-access-token` |
| `HARBOR_REGISTRY` | `192.168.1.7:5000` from the root `.env` |
| `HARBOR_REGISTRY_URL` | Derived as `http://${HARBOR_REGISTRY}` |
| `HARBOR_IMAGE` | Derived as `${HARBOR_REGISTRY}/nyc-data-platform` |

Each module Jenkinsfile enables `withFolderProperties()` and reads these values
from `env`. Branch-aware jobs override `GITHUB_BRANCH` with `BRANCH_NAME` when
checking out source. `HARBOR_IMAGE` is the Harbor project path. The setup script also
sets the Jenkins account in `JENKINS_USER_ID` (defaulting to `JENKINS_USER`)
to the timezone in `JENKINS_USER_TIMEZONE` (default `Asia/Ho_Chi_Minh`). The API
account needs Jenkins administrator permission for this setting. Each pipeline
appends its own image name and tags successful builds with
`1.<Jenkins build number>`. For example, the Cassandra pipeline publishes
`localhost:5000/nyc-data-platform/data-source-cassandra:1.12`. Build numbers are
independent per Jenkins job, so version sequences are independent per image.
Bump the leading `1` in that module's Jenkinsfile when starting a new major
image version. To override a default for one setup, export the variable before
running the script. For example:

```bash
export GITHUB_CREDENTIALS_ID='github-dataplatform-personal-access-token'
export GITHUB_BRANCH='dev'
export HARBOR_CREDENTIALS_ID='nyc-data-platform-harbor-access-token'
set -a
source .env
set +a
```

Set the Jenkins API connection values in the current shell, then run the script
from the repository root:

```bash
export JENKINS_URL='http://localhost:8081'
export JENKINS_USER='your-jenkins-username'
export JENKINS_API_TOKEN='your-jenkins-api-token'
export JENKINS_USER_ID='your-jenkins-user-id'
export JENKINS_USER_TIMEZONE='Asia/Ho_Chi_Minh'
./src/jenkins/create-pipelines.sh
```

For Multibranch jobs, Jenkins uses the branch name as `BRANCH_NAME`; `main`
publishes tags like `1.12` and `dev` publishes versioned tags like `1.12-dev`.
The feature-store Multibranch `dev` job additionally updates the shared `dev`
tag before deploying Feast API, so Airflow and the API pull the same image.
Rerunning
`create-pipelines.sh` updates existing single-branch jobs to the selected
`GITHUB_BRANCH` instead of leaving their prior SCM branch unchanged.

If you keep these values in a local `.env.jenkins` file, export them when
sourcing it so child processes can read them:

```bash
set -a
source .env.jenkins
set +a
./src/jenkins/create-pipelines.sh
```

Do not commit `.env.jenkins` or share the Jenkins API token. The setup script
uses it to query and configure Jenkins jobs; it is separate from the GitHub and
Harbor credentials stored inside Jenkins.

## GitHub webhook

The jobs are configured for GitHub push notifications. Add a webhook to the
GitHub repository with this payload URL:

```text
http(s)://<jenkins-host>/github-webhook/
```

The Jenkins controller must be reachable by GitHub. A local-only address such
as `localhost` is not reachable from GitHub; use a publicly reachable Jenkins
URL or a suitable tunnel/reverse proxy. Configure push events for the webhook.

## Jobs and Script Paths

`create-pipelines.sh` creates the retained single-branch jobs. The Groovy script
creates their Multibranch equivalents from the same module Jenkinsfile paths.
To add or remove a module pipeline, update both lists and add or remove the
corresponding module `Jenkinsfile`.
