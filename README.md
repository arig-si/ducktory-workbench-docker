# ducktory-workbench-docker

A Ducktory Workbench Provider that supplies Workbenches as Docker containers.

It connects out to Matara over a WebSocket and speaks the [Workbench Provider protocol](https://github.com/arig-si/matara/blob/main/docs/execution/workbench-provider-protocol.md). Matara asks what it offers, asks it for Workbenches, and asks it for an agent of a Harness in a Workbench. The provider runs the agent inside the Workbench's container and carries the agent's ACP messages between the agent's standard streams and Matara.

> Found a bug or have an idea? Open an issue in [arig-si/matara-ce](https://github.com/arig-si/matara-ce/issues). This repository does not take issues; report security problems privately through its Security tab.

## What it does

- A Workbench is one container of its offer's image, kept running. A missing image is pulled. The Workbench is `creating` until the container runs, then `ready`, or `failed` with the Docker error. Its `reference` is `docker:<short container id>`.
- Containers carry labels with the Workbench Provider's id, the Workbench's id and the offer. After a restart the provider finds its Workbenches again from Docker, so `workbench/list` is true and capacity counts them. The provider restarts each container it adopts, so no agent process from before the restart survives. `workbench/list` shows what Docker says: a container that is not running is `failed` and keeps its place in the capacity.
- An agent is the Harness's `command`, run with `docker exec` in the Workbench's container, with the variables of the Harness's `env_file`. Each line the command writes to stdout is a `client/message`; each `agent/message` is a line on its stdin. stderr goes to the log. When the command ends, `agent/exited` carries its exit code. If the provider loses the agent's streams, or the process outlives its stdout, it restarts the container and sends `agent/exited` without a code; the Workbench can then get a new agent. A message that does not fit in one frame (8,000,000 bytes) is dropped and logged.
- Workbenches and agents survive a dropped connection. The provider keeps the last 1000 `client/message`s (at most 16 MB) of each agent, and `agent/attach` replays those after the server's `lastReceived`, or answers "Messages gone". Agents do not survive a restart of the provider, because adopting a Workbench restarts its container.
- Stopping the provider leaves the containers running.

## Configuration

```yaml
matara_url: wss://matara.example.com/workbench-provider/v1/socket
token_file: /etc/matara/provider-token
offers:
  - name: general
    labels: { os: linux }
    capacity: 4
    image: ghcr.io/arig-si/matara-workbench:latest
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
| `harnesses.<name>.command` | The command and arguments that start the agent inside the container. The image must contain it. |
| `harnesses.<name>.env_file` | Optional. `NAME=value` lines (comments, `export` and quotes allowed) for the agent's environment, such as model credentials. Read each time an agent starts. |

A Harness that is not in `harnesses` gets "Unsupported Harness".

## Run it

Build with the Rust toolchain in `mise.toml`, and run it on a machine whose Docker socket it can reach (`DOCKER_HOST` is honored):

```sh
cargo build --release
target/release/ducktory-workbench-docker /etc/matara/workbench-provider.yaml
```

The configuration path is the only argument; it defaults to `/etc/matara/workbench-provider.yaml`. Logs are JSON on stderr, filtered by `DUCKTORY_LOG` (default `info`).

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
