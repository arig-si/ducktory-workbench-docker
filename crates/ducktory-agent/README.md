# ducktory-agent

The agent of the Ducktory Harness. The Workbench Provider runs it beside the provider, not in the container, and talks to it in ACP lines on stdin and stdout.

What follows is ACP version 1; [version 2](#acp-version-2) differs as described there. The agent declares `agentCapabilities.mcpCapabilities.acp` and accepts only `acp` MCP servers in `session/new`, with the working directory `/workspace`. It discovers each server's tools with `tools/list` and forwards `tools/call` as `mcp/message`.

## Tools

The agent's own tools act in the Workbench's container, through the Docker API (`DOCKER_HOST` is honored), with `/workspace` as the working directory:

- `shell(command, timeout_seconds?)` runs `sh -c` and returns when the command itself ends, even if it left a process in the background. A command still running after the timeout (default 600 s, at most 3600 s) is killed, with its children, and what it wrote is returned with a note. The answer has stdout, stderr and a non-zero exit code.
- `read(path, offset?, length?)` returns a window of a UTF-8 file (default 128 KiB from byte 0, at most 512 KiB), and says where to continue when the file has more.
- `write(path, content)` replaces a file and makes missing directories. The content goes through stdin, so its size and characters do not matter; a refused write reports the shell's error.

Each command is tagged with an environment variable, and killing finds the processes by it in `/proc`, so the image needs `sh`, `tr` and `grep`. A cancelled Turn (`session/cancel`) or a lost connection kills what the Turn started the same way.

Output keeps its first and last 64 KiB per stream and says how much was cut; a long result is cut again for the model, see below. The tools of MCP servers come on top of these; one that has the name of an own tool, or an unusable name, fails the prompt with the reason (the session stays usable), and every page of `tools/list` is read.

## Progress and the todo list

While a Turn runs the agent sends standard `session/update`s: `agent_message_chunk` for the model's text as it streams, `tool_call` (`in_progress`, with the input) when a tool starts and `tool_call_update` (`completed` or `failed`, with the output, cut at 8 KiB) when it ends. Tools of MCP servers are reported the same way.

The agent has Strands' `todo_write` tool, with its reminders, so the model keeps a task list on long work. Each `todo_write` also goes out as an ACP `plan` update. The list is saved with the session.

## Sessions

`session/new` answers with a session id the agent made up. After every message the agent saves the session (the history, the system prompt and the cost so far) with Strands' `SessionManager`, in the `sessions` folder of `DUCKTORY_DATA_DIR`. A new process answers `initialize` with `sessionCapabilities.resume` and `session/resume` loads that session: the history and the running cost go on where they stopped, nothing is replayed, and the MCP servers and system prompt of the request apply. A session id that was never saved is refused. A tool call that had no result when the process died gets an error result saying so.

## Long conversations and retries

Strands' automatic context management keeps the history within the model's context: tool results over about 1,500 tokens are cut to a preview (the model can read the rest with the `retrieve_context` tool), and the oldest messages are summarized once the context is 85 % full. A failed model call (a throttle or a network error) is retried by Strands' default strategy, within the Turn timeout.

## Model and cost

`session/new` offers one `select` option, category `model`, with the configured models; the first is the default. `session/set_config_option` changes it until the first prompt. A value that is not offered is refused.

`session/cancel` asks Strands to cancel the running Turn. A running `shell` command or MCP call ends at once (the command is killed), and the Turn answers with the stop reason `cancelled`. The history keeps the prompt, what was done and a "Cancelled by user" message, so the model knows on the next prompt. If the Turn has not ended 15 seconds after the cancel, the agent stops waiting for it. An error from the model, the call limit or the timeout is the ACP error's message (without the API key) and is written to stderr.

After each model call the agent sends `session/update` `usage_update` with `used` (the input tokens of that call), `size` 0 (the context window is not known) and `cost.amount`, the session's running cost in USD, from the model's prices. A model without `input` and `output` prices reports no cost. The turn's token usage is also in the prompt response.

A Turn ends with an error after `DUCKTORY_MAX_MODEL_CALLS` model calls or `DUCKTORY_TURN_TIMEOUT_SECONDS` seconds.

What a failed Turn did stays in the history, followed by the error, so the model knows on the next prompt. The one exception is a request the model refuses (HTTP 400, 413 or 422, or a context that stays too long): keeping it could fail every later prompt the same way, so the history is cut back to before the Turn.

## ACP version 2

A client that sends `initialize` with `protocolVersion` 2 gets version 2 on that connection. The tools, sessions, model option and cost are as above, in version 2's shapes:

- The agent declares `capabilities.session.systemPrompt` and `capabilities.session.mcp.acp`, and also answers `session/list` and `session/close`. A process holds one session at a time.
- `session/prompt` is answered with a `messageId` once the prompt is in the history. `user_message` and `state_update` `running` follow, and `idle` ends the work with the stop reason `end_turn`, `cancelled`, `max_tokens`, `max_turn_requests`, or `error` with the reason. A prompt that cannot be started, for example because the MCP tools cannot be listed, is answered with an error instead.
- A prompt that arrives while the agent works is inserted before the next request to the model, and answered then; a running tool is not interrupted for it. If the model has already finished, the same work goes on with that prompt, without an `idle` between. `session/cancel` and `session/close` refuse prompts still waiting. A repeated `idempotencyKey` does not insert a prompt again.
- A `session/resume` of the open session that changes its MCP servers or system prompt applies from the next work, and waiting prompts wait for it.
- Tool calls are `tool_call_update`s and the todo list is a `plan_update`. Token usage is not sent.
- `session/resume` with `replayFrom` `{"type": "start"}` replays the session from the `history` folder of `DUCKTORY_DATA_DIR`. It holds what was said on version 2 only: turns made on version 1 are not replayed, though the model still has them.

## Environment

| Variable | Meaning |
| --- | --- |
| `DUCKTORY_CONTAINER` | The id of the Workbench's container. |
| `DUCKTORY_API_KEY` | The model API key. |
| `DUCKTORY_BASE_URL` | The OpenAI-compatible API, version included. |
| `DUCKTORY_API` | `responses` (default) or `chat`. |
| `DUCKTORY_MODELS` | JSON: `[{"id": "...", "input": 1.0, "output": 2.0, "cached_read": 0.1, "cached_write": 1.25, "context_window": 128000}]`, prices in USD per million tokens, all optional, and the context size in tokens. |
| `DUCKTORY_DATA_DIR` | The agent's data folder, one per Workbench. It keeps its sessions in `sessions` below it, and what version 2 replays in `history`. |
| `DUCKTORY_MAX_MODEL_CALLS` | Model calls allowed in one Turn. |
| `DUCKTORY_TURN_TIMEOUT_SECONDS` | Seconds allowed for one Turn. |

The provider sets all of them from its configuration.

## Test

```sh
cargo test -p ducktory-agent
```

The tests run the binary against a scripted OpenAI-compatible server and a scripted ACP client. The test that runs the tools in a real container needs Docker and the `alpine:3` image: `cargo test -p ducktory-agent -- --include-ignored`.
