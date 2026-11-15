#!/bin/sh
set -eu

key_file="${JENKINS_AGENT_SSH_PUBKEY_FILE:-/run/jenkins-agent/authorized_key}"

if [ ! -r "$key_file" ]; then
    echo "Jenkins agent public key is not readable: $key_file" >&2
    exit 1
fi

JENKINS_AGENT_SSH_PUBKEY="$(tr -d '\r\n' < "$key_file")"
if [ -z "$JENKINS_AGENT_SSH_PUBKEY" ]; then
    echo "Jenkins agent public key file is empty: $key_file" >&2
    exit 1
fi
export JENKINS_AGENT_SSH_PUBKEY

# Keep SSH host keys stable across container recreation so Jenkins can retain
# its host-key trust for this node.
host_key_dir="${JENKINS_AGENT_SSH_HOST_KEY_DIR:-/var/jenkins-agent-host-keys}"
mkdir -p "$host_key_dir"
for key in "$host_key_dir"/ssh_host_*_key; do
    [ -f "$key" ] || continue
    cp "$key" "/etc/ssh/${key##*/}"
done
ssh-keygen -A
for key in /etc/ssh/ssh_host_*_key /etc/ssh/ssh_host_*_key.pub; do
    [ -f "$key" ] || continue
    cp "$key" "$host_key_dir/"
done
chmod 0600 "$host_key_dir"/ssh_host_*_key
chmod 0644 "$host_key_dir"/ssh_host_*_key.pub

# Supplementary Docker socket groups from Compose are not inherited by SSH
# logins, so add the Jenkins account to the socket's host-mapped group.
docker_gid="$(stat -c '%g' /var/run/docker.sock)"
docker_group="$(getent group "$docker_gid" | cut -d: -f1)"
if [ -z "$docker_group" ]; then
    docker_group=host-docker
    groupadd --gid "$docker_gid" "$docker_group"
fi
usermod --append --groups "$docker_group" jenkins

# Harbor publishes HTTP on the Docker host's port 5000. Make that endpoint
# available as localhost inside the agent for `docker login`; image pushes are
# handled by the host Docker daemon through the mounted socket.
socat TCP4-LISTEN:5000,bind=127.0.0.1,fork,reuseaddr TCP4:host.docker.internal:5000 &

exec setup-sshd "$@"
