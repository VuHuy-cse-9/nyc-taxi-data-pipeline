FROM docker:28.1.1-cli AS docker-cli

FROM jenkins/inbound-agent:3395.v6e5377b_0fb_3c-5-jdk25

USER root

RUN apt-get update \
    && apt-get install --no-install-recommends -y \
        ca-certificates \
        curl \
        git \
        python3 \
        python3-venv \
        socat \
    && rm -rf /var/lib/apt/lists/*

COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=ghcr.io/astral-sh/uv:0.13.7 /uv /uvx /usr/local/bin/

ENV UV_PYTHON=3.11 \
    UV_PYTHON_INSTALL_DIR=/opt/uv/python

RUN uv python install 3.11 \
    && chmod -R a+rX /opt/uv/python

USER jenkins
