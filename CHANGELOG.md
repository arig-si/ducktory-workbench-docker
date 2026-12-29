# Changelog

All notable changes to ducktory-workbench-docker are listed here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Removed

- Drop ACP version 1 from the Ducktory Harness (#28)

### Added

- Answer file/read by sending a Workbench file to an address (#32)
- Put Matara's address and the Worker's token in every Workbench (#25)
- Answer ACP version 2 in the Ducktory Harness (#26)
- Run commands in the background, on a terminal and with input in the Ducktory Harness (#30)
- `agent/start` may carry `inference`: the Ducktory Harness then uses the model an Extension offers at Matara instead of the configured one. `env_file`, `base_url` and `models` of `harnesses.ducktory` are optional. (#24)
- `file/write` fetches an `https` URL and writes it as a file in a ready Workbench, whole or not at all. (#23)
- The Claude Code Workbench image has the agent user's `~/.local/bin` first on `PATH`, for the agent and for `workbench/exec`. (#21)
- `workbench/exec` runs a command in a ready Workbench as the agent's user and returns its exit code, stdout and stderr. The Claude Code Workbench image includes `curl`. (#20)
- `workbenches.network` puts every Workbench container on a Docker network, and `workbenches.labels` adds labels to it. (#19)
- A `Dockerfile` builds an image with the provider and `ducktory-agent`, run with the host's Docker socket mounted. (#18)
- The provider reads its configuration file, connects to Matara with its token, initializes, answers `offers/list` and keeps the connection alive. After a drop it connects again, waiting longer after each failed attempt, as the closing code says. (#2)
- A Workbench is one container of its offer's image, kept running. `workbench/create` answers at once and `workbench/changed` follows with `ready` or `failed`. `workbench/list` and `workbench/destroy` work, and capacity counts Workbenches. After a restart the provider finds its Workbenches again from Docker's labels. (#3)
- `agent/start` runs the Harness's `command` inside the Workbench's container with the variables of its `env_file`. The agent's stdout lines become `client/message`, each `agent/message` becomes a line on its stdin, and `agent/exited` carries the exit code. `agent/attach` replays the messages a dropped connection missed, or answers "Messages gone" when the provider no longer keeps them. A Harness that is not configured gets "Unsupported Harness". (#4)
- The README says what the provider is, how to configure and run it, and how it reacts to the server's closing codes. (#5)
- The repository skeleton: a Rust crate and CI. (#1)
- An image for Claude Code Workbenches (`images/claude-code`): Node, git and the ACP adapter `@agentclientprotocol/claude-agent-acp` 0.109.1, run as a non-root user, with an example configuration. (#7)
- `harnesses.ducktory` configures the Ducktory Harness, an agent the provider runs itself beside the provider, not in the container: `env_file`, `base_url`, `models` (with optional prices), `max_model_calls` and `turn_timeout_seconds`. `agent/start` with `"harness":"ducktory"` runs the `ducktory-agent` executable that lies beside the provider (or the one in `DUCKTORY_AGENT`) and hands it these settings and the container's id in its environment. (#8)
- `ducktory-agent`, the agent of the Ducktory Harness, is a crate of this repository. It speaks ACP on stdio, declares `agentCapabilities.mcpCapabilities.acp` and uses the MCP servers Matara offers in `session/new`. Matara chooses its model with `session/set_config_option`, among the configured `models`. It calls an OpenAI-compatible API (`api: chat` or `responses`) and reports the session's cost, from the configured prices, as ACP `usage_update`. (#9)
- `agent/stop` ends a Workbench's agent: the container is restarted, so the agent's processes end and its files stay, and no `agent/exited` follows. The provider keeps more `client/message`s per agent for `agent/attach`: 50,000 messages or 128 MiB by default, set with `kept_messages` and `kept_mebibytes`. (#13)
- The Ducktory Harness's agent works in the Workbench's container: its `shell`, `read` and `write` tools run in `/workspace` through the Docker API of the provider's host. (#10)

- The Ducktory agent resumes a session: `session/resume` in a new process loads the saved history and goes on with the same cost. Sessions are saved after every message in the agent's data folder, `data_dir` (default `ducktory-data`), one folder per Workbench, which the provider deletes with the Workbench. The agent retries failed model calls, summarizes a long history, and cuts long tool results to a preview the model can retrieve in full; a model's `context_window` is optional. (#14)

- The Ducktory agent reports a Turn while it runs: the model's text as `agent_message_chunk`s and every tool call as `tool_call` and `tool_call_update`. It has a `todo_write` tool, shown to the client as a `plan`. `session/cancel` now cancels cooperatively: a running command is killed and the Turn ends as `cancelled`, and the history keeps what was done. (#15)
- Both sides confirm receipt with `messages/ack`. The provider sends one within `ack_interval_milliseconds` (default 1000) of receiving `agent/message`s, at most one per interval, and stops keeping the `client/message`s an incoming `messages/ack` confirms, so `kept_messages` and `kept_mebibytes` bound what is unconfirmed. (#17)

### Changed

- Take a session's directory from the request in the Ducktory Harness (#31)

### Fixed

- Keep what a failed Turn did in the Ducktory agent's history (#27)
- The Ducktory agent: a failed or clashing MCP tool list fails that prompt with the reason instead of ending the session, and every page of `tools/list` is read. `session/cancel` ends the Turn and stops its commands. A command past its timeout, or left behind by a cancelled Turn, is killed with its children and its output so far is returned; a command that leaves a background process returns when it exits. Output keeps its end as well as its start, `read` takes an offset and length, and a refused `write` says why. The history is repaired after a cancel or error, an unchanged model is accepted after the first prompt, and errors say what happened. (#11)
- `agent/start` starts a new agent when the last one has exited, and ends what it left in the container; before, it answered `{}` and started nothing. (#12)
- The README lists every environment variable the Ducktory agent gets from the provider, and its examples name the offer `matara-workbench`.
- The Ducktory agent gets the proxy and certificate variables of the provider (`HTTPS_PROXY`, `NO_PROXY`, `SSL_CERT_DIR` and the like). A missing `ducktory-agent` executable stops the provider at startup, a missing `DUCKTORY_API_KEY` fails `agent/start`, both with a clear message in the log, and the agent's stderr is logged as a warning. (#12)
- The provider connects over `wss://`; it had no TLS crypto provider. (#6)
- A connection that the server silently drops is noticed: connecting has a timeout, and 90 seconds without anything from the server end the connection. (#6)
- A server that accepts the connection and closes it at once no longer gets a reconnect every second; the waiting starts over only after a connection stayed up for a minute, and a `4000` close waits at least one second. (#6)
- The token no longer reaches the logs, however `DUCKTORY_LOG` is set. (#6)
- A request before `initialize` is answered, a broken reply from the server is ignored, and an `initialize` error is handled when it arrives. (#6)
