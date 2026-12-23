FROM node:22-bookworm-slim

ARG CLAUDE_AGENT_ACP_VERSION=0.109.1

RUN apt-get update \
 && apt-get install -y --no-install-recommends git ca-certificates curl openssh-client \
 && rm -rf /var/lib/apt/lists/*

RUN npm install --global --omit=dev "@agentclientprotocol/claude-agent-acp@${CLAUDE_AGENT_ACP_VERSION}" \
 && npm cache clean --force \
 && mkdir -p /opt/matara/bin \
 && ln -s "$(npm prefix --global)/bin/claude-agent-acp" /opt/matara/bin/claude-agent-acp

RUN mkdir -p /workspace && chown node:node /workspace

USER node
ENV HOME=/home/node
ENV PATH="/home/node/.local/bin:${PATH}"
WORKDIR /workspace
