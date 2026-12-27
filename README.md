# ducktory-workbench-docker

A Ducktory Workbench Provider that supplies Workbenches as Docker containers.

It connects out to Matara over a WebSocket and speaks the [Workbench Provider protocol](https://github.com/arig-si/matara/blob/main/docs/workbench-provider-protocol.md). Matara asks what it offers, asks it for Workbenches, and asks it for an agent of a Harness in a Workbench. The provider runs the agent inside the Workbench's container and carries the agent's ACP messages between the agent's standard streams and Matara.

> Found a bug or have an idea? Open an issue in [arig-si/matara-ce](https://github.com/arig-si/matara-ce/issues). This repository does not take issues; report security problems privately through its Security tab.

## What it does

- A Workbench is one container of its offer's image, kept running. A missing image is pulled. The Workbench is `creating` until the container runs, then `ready`, or `failed` with the Docker error. Its `reference` is `docker:<short container id>`.
- Every process in a Workbench has `MATARA_URL`, the `http(s)` address of the Matara in `matara_url`, and `MATARA_TOKEN`, the `accessToken` of `workbench/create`, in its environment. The token is not logged; whoever may use the host's Docker can read it from the container.
- Containers carry labels with the Workbench Provider's id, the Workbench's id and the offer. After a restart the provider finds its Workbenches again from Docker, so `workbench/list` is true and capacity counts them. The provider restarts each container it adopts, so no agent process from before the restart survives. `workbench/list` shows what Docker says: a container that is not running is `failed` and keeps its place in the capacity.
- An agent is the Harness's `command`, run with `docker exec` in the Workbench's container, with the variables of the Harness's `env_file`. Each line the command writes to stdout is a `client/message`; each `agent/message` is a line on its stdin. stderr goes to the log. When the command ends, `agent/exited` carries its exit code. If the provider loses the agent's streams, or the process outlives its stdout, it restarts the container and sends `agent/exited` without a code; the Workbench can then get a new agent. A message that does not fit in one frame (8,000,000 bytes) is dropped and logged.
- Workbenches and agents survive a dropped connection. Both sides confirm receipt with `messages/ack` (`workbenchId`, `lastReceived`): after receiving `agent/message`s the provider sends one within `ack_interval_milliseconds` (default 1000) and at most one per interval, and on an incoming `messages/ack` it drops the `client/message`s up to its number (a number higher than the provider sent is ignored). The provider keeps the unconfirmed `client/message`s of each agent, at most `kept_messages` (default 50,000) and `kept_mebibytes` (default 128 MiB), and `agent/attach` replays those after the server's `lastReceived`, or answers "Messages gone". Agents do not survive a restart of the provider, because adopting a Workbench restarts its container.
- `workbench/exec` runs a command in the container of a ready Workbench with `docker exec`, as the image's user, in its home and working directory, like a Harness's `command`. A command that outlives `timeoutMs` is killed with every process that inherited its environment. Its output is read until Docker ends the stream, which it does about 2 seconds after the command exits when a process left behind still holds it; what that process writes later is not in the answer. Should the stream still be open 5 seconds after the exit, the answer says `truncated`. If `stdout` and `stderr` together would not fit in one frame, more is cut from their start.
- `file/write` fetches a URL and streams it into a file of a ready Workbench, as the image's user, relative paths starting in its working directory. The provider makes the request itself, without its token, honoring the proxy variables. The file is written beside its destination as `<name>.<id>.part` and renamed once it is whole; the image needs `sh`, `wc` and an `mv` that knows `-T`. A failure is "Transfer failed" with the reason, and the URL is never logged.
- `file/read` streams a file of a ready Workbench in a `PUT` request to a URL, under the same rules. The image needs `sh`, `wc` and `cat`.
- `agent/stop` ends the Workbench's agent and answers once it has ended, without `agent/exited`. The container is restarted, so processes end but files stay, including the agent's home directory. It succeeds when the Workbench has no agent. Afterwards `agent/attach` answers "Unknown agent", and the next `agent/start` numbers its messages from 1.
- Stopping the provider leaves the containers running.

## Configuration

```yaml
matara_url: wss://matara.example.com/workbench-provider/v1/socket
token_file: /etc/matara/provider-token
offers:
  - name: matara-workbench
    labels: { os: linux }
    capacity: 4
    image: ghcr.io/arig-si/matara-workbench:latest
workbenches:
  network: matara-workbenches
  labels:
    com.docker.compose.project: matara-workbenches
harnesses:
  claude-code:
    command: [/opt/matara/bin/claude-agent-acp]
    env_file: /etc/matara/claude.env
```

| Key | Meaning |
| --- | --- |
| `matara_url` | The server's `ws://` or `wss://` address. Use `wss` unless the connection never leaves a trusted network. |
| `token_file` | A file holding the token Matara issued to the Workbench Provider. It is read again before each connection attempt, so a new token needs no restart. |
| `offers[].name`, `labels`, `capacity` | What `offers/list` answers. `capacity` is the number of Workbenches of the offer that exist at once. |
| `offers[].image` | The Docker image of the offer's Workbenches. |
| `workbenches.network` | Optional. The Docker network every Workbench container joins. It must exist. Default: Docker's default network. |
| `workbenches.labels` | Optional. Labels every Workbench container gets beside the three the provider sets itself, whose names are refused here. |
| `kept_messages`, `kept_mebibytes` | Optional. How many `client/message`s, and how many MiB of them, the provider keeps per agent for `agent/attach`. Default 50000 and 128. |
| `ack_interval_milliseconds` | Optional. The longest the provider waits before it acknowledges received `agent/message`s with `messages/ack`, and the least between two acknowledgements. Default 1000. |
| `harnesses.<name>.command` | The command and arguments that start the agent inside the container. The image must contain it. |
| `harnesses.<name>.env_file` | Optional. `NAME=value` lines (comments, `export` and quotes allowed) for the agent's environment, such as model credentials. Read each time an agent starts. |

A Harness that is not in `harnesses` gets "Unsupported Harness".

### The Ducktory Harness

`ducktory` is a Harness the provider knows. Its agent, `ducktory-agent`, is not run in the container but by the provider, beside it, and is given the Workbench's container. The provider finds the executable beside its own, or at the path in `DUCKTORY_AGENT`.

```yaml
harnesses:
  ducktory:
    env_file: /etc/matara/ducktory.env   # DUCKTORY_API_KEY=...
    base_url: https://api.openai.com/v1
    api: responses
    models:
      - gpt-5
      - { id: gpt-5-mini, input: 0.25, output: 2.0, cached_read: 0.025 }
    max_model_calls: 200
    turn_timeout_seconds: 7200
    data_dir: /var/lib/ducktory/data
```

| Key | Meaning |
| --- | --- |
| `env_file` | The agent's environment, such as `DUCKTORY_API_KEY`. The agent gets nothing else from the provider's environment but `DOCKER_HOST`, `DOCKER_CERT_PATH`, `DOCKER_TLS_VERIFY`, `DOCKER_API_VERSION`, `DUCKTORY_LOG`, `SSL_CERT_FILE`, `SSL_CERT_DIR` and the proxy variables (`HTTPS_PROXY`, `HTTP_PROXY`, `ALL_PROXY`, `NO_PROXY`, in upper and lower case). |
| `base_url` | The OpenAI-compatible API, version included. |
| `api` | Optional. `responses` (default) or `chat`: which OpenAI API the agent calls. Many compatible servers offer only `chat`. |
| `models` | The models Matara can choose from; the first is the default. A price is USD per million tokens (`input`, `output`, `cached_read`, `cached_write`); a model without prices reports no cost. `context_window` is the model's context size in tokens; without it the agent uses what it knows of the model, or a default, to decide when to summarize. |
| `data_dir` | Optional, default `ducktory-data` (relative to the provider's working directory). The agent's data folder, one per Workbench; it keeps its sessions in `sessions` below it. the provider deletes a Workbench's folder when the Workbench is destroyed. A new agent process resumes its session (`session/resume`) from it. |
| `max_model_calls`, `turn_timeout_seconds` | Limits of one Turn. Defaults: 200 and 7200. |

Leave out `env_file`, `base_url` and `models` when every model comes from Matara. An `agent/start` with `inference` brings its own: the agent then calls that path at the Matara of `matara_url`, with the model and the key it was given, and not the API configured here.

The agent, [`crates/ducktory-agent`](crates/ducktory-agent), gets these as `DUCKTORY_BASE_URL`, `DUCKTORY_API`, `DUCKTORY_MODELS` (JSON), `DUCKTORY_MAX_MODEL_CALLS`, `DUCKTORY_TURN_TIMEOUT_SECONDS` and `DUCKTORY_DATA_DIR` (the Workbench's folder), and the container's id as `DUCKTORY_CONTAINER`.

## A Workbench image for Claude Code

`images/claude-code/Dockerfile` builds an image for Workbenches that run Claude Code: Node 22, git, ssh, curl, and the stock ACP adapter [`@agentclientprotocol/claude-agent-acp`](https://www.npmjs.com/package/@agentclientprotocol/claude-agent-acp), pinned to 0.109.1, the version that declares support for MCP servers of type `acp`. The adapter is at `/opt/matara/bin/claude-agent-acp`, and runs as the non-root user `node` with a writable home (`/home/node`) and the working directory `/workspace`. `/home/node/.local/bin` is first on the `PATH` of the agent and of `workbench/exec`, so a tool installed there is found by name. Build it locally; nothing is published:

```sh
docker build -t ducktory-workbench-claude-code:local images/claude-code
```

[`examples/claude-code.yaml`](examples/claude-code.yaml) is a configuration whose offer uses that image and whose `claude-code` Harness starts the adapter. Its `env_file` holds the model credentials, one of:

```sh
ANTHROPIC_API_KEY=sk-ant-...
CLAUDE_CODE_OAUTH_TOKEN=...
```

Keep the file readable only by the user that runs the provider. A test that needs Docker builds the image and checks, without credentials, that the adapter answers an ACP version 2 `initialize` through the provider and declares `capabilities.session.mcp.acp`.

## Run it

Build with the Rust toolchain in `mise.toml`, and run it on a machine whose Docker socket it can reach (`DOCKER_HOST` is honored):

```sh
cargo build --release
target/release/ducktory-workbench-docker /etc/matara/workbench-provider.yaml
```

The configuration path is the only argument; it defaults to `/etc/matara/workbench-provider.yaml`. Logs are JSON on stderr, filtered by `DUCKTORY_LOG` (default `info`).

### In a container

The `Dockerfile` builds an image with the provider and `ducktory-agent`. Mount the Docker socket of the host whose Docker it uses, the configuration and the files the configuration names:

```sh
docker build -t ducktory-workbench-docker:local .
docker run -d --restart unless-stopped \
  -v /var/run/docker.sock:/var/run/docker.sock \
  -v /etc/matara:/etc/matara:ro \
  -v ducktory-data:/var/lib/ducktory \
  ducktory-workbench-docker:local
```

The provider runs as root, to use the socket, which gives it control of the host's Docker. Its working directory is `/var/lib/ducktory`, where the Ducktory Harness keeps its data by default. Workbench containers are started by the host's Docker beside the provider's container, not inside it, so the address in `matara_url` must be reachable from them too: agents clone Repositories from it.

If the connection drops, the provider connects again, waiting 1 second and then longer after each failed attempt, up to 60 seconds. It reacts to the server's closing codes as the protocol says: it reconnects at once after `4000`, waits five minutes after `4002` (another process uses the same Workbench Provider), keeps trying with the token file's current content after a refused token (`401`, `4003`), and exits with an error after `1003`, `1007`, `1009`, `4001` and `400`, which mean the provider is at fault.

## Development

```sh
cargo fmt --all --check
cargo clippy --all-targets -- -D warnings
cargo test -- --include-ignored
```

Most tests run the provider against a scripted server over a real WebSocket, with a fake Docker. The tests marked `#[ignore]` need a Docker daemon: they use the public `alpine:3` image and a shell script standing in for an agent. Plain `cargo test` skips them.

See [CONTRIBUTING.md](CONTRIBUTING.md) for the DCO sign-off, changelog and pull request rules.

## Licence

[Apache License 2.0](LICENSE).
