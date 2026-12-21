# ducktory-agent

The agent of the Ducktory Harness. The Workbench Provider runs it beside the provider, not in the container, and talks to it in ACP lines on stdin and stdout.

It declares `agentCapabilities.mcpCapabilities.acp` and accepts only `acp` MCP servers in `session/new`, with the working directory `/workspace`. It discovers each server's tools with `tools/list` and forwards `tools/call` as `mcp/message`.

## Tools

The agent's own tools act in the Workbench's container, through the Docker API (`DOCKER_HOST` is honored), with `/workspace` as the working directory:

- `shell(command, timeout_seconds?)` runs `sh -c`; the answer has stdout, stderr and a non-zero exit code. A command still running after the timeout (default 600 s, at most 3600 s) is abandoned, not killed.
- `read(path)` returns a UTF-8 file.
- `write(path, content)` replaces a file and makes missing directories. The content goes through stdin, so its size and characters do not matter.

Output is cut at 256 KiB per stream. The tools of MCP servers come on top of these.

## Model and cost

`session/new` offers one `select` option, category `model`, with the configured models; the first is the default. `session/set_config_option` changes it until the first prompt. A value that is not offered is refused.

After each model call the agent sends `session/update` `usage_update` with `cost.amount`, the session's running cost in USD, from the model's prices. A model without `input` and `output` prices reports no cost. The turn's token usage is also in the prompt response.

A Turn ends with an error after `DUCKTORY_MAX_MODEL_CALLS` model calls or `DUCKTORY_TURN_TIMEOUT_SECONDS` seconds.

## Environment

| Variable | Meaning |
| --- | --- |
| `DUCKTORY_CONTAINER` | The id of the Workbench's container. |
| `DUCKTORY_API_KEY` | The model API key. |
| `DUCKTORY_BASE_URL` | The OpenAI-compatible API, version included. |
| `DUCKTORY_API` | `responses` (default) or `chat`. |
| `DUCKTORY_MODELS` | JSON: `[{"id": "...", "input": 1.0, "output": 2.0, "cached_read": 0.1, "cached_write": 1.25}]`, prices in USD per million tokens, all optional. |
| `DUCKTORY_MAX_MODEL_CALLS` | Model calls allowed in one Turn. |
| `DUCKTORY_TURN_TIMEOUT_SECONDS` | Seconds allowed for one Turn. |

The provider sets all of them from its configuration.

## Test

```sh
cargo test -p ducktory-agent
```

The tests run the binary against a scripted OpenAI-compatible server and a scripted ACP client. The test that runs the tools in a real container needs Docker and the `alpine:3` image: `cargo test -p ducktory-agent -- --include-ignored`.
