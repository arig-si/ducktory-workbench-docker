# ducktory-agent

The agent of the Ducktory Harness. The Workbench Provider runs it beside the provider, not in the container, and talks to it in ACP version 2 lines on stdin and stdout. An `initialize` with `protocolVersion` 1 is refused with `-32022` (Unsupported protocol version).

The agent declares `capabilities.session.systemPrompt` and `capabilities.session.mcp.acp`, and accepts only `acp` MCP servers. It discovers each server's tools with `tools/list` and forwards `tools/call` as `mcp/message`.

## Tools

The agent's own tools act in the Workbench's container, through the Docker API (`DOCKER_HOST` is honored). They work in the session's `cwd`, and a relative path starts there:

- `shell({cmd, cwd?, timeout_sec?, bg?, pty?})` runs `sh -c` and answers with what the command wrote, stdout and stderr together, and a non-zero exit code.
- `write_stdin({task_id, data? | data_file?, close?})` writes to the input of a task: `data` as it is, or the bytes of `data_file`, a file in the Workbench. `close: true` closes the input after the write, so a program that reads to the end of its input finishes; with `data: ""` it only closes.
- `task_stop({task_id, force?})` sends the task's processes `TERM`, waits up to 5 seconds and says whether the task ended and how many of its processes still run; `force: true` sends `KILL`. It also reaches the processes that an ended task left behind.
- `task_list({})` lists every task, newest first, with its state, exit code, output file and command.
- `read(path, offset?, length?)` returns a window of a UTF-8 file (default 128 KiB from byte 0, at most 512 KiB), and says where to continue when the file has more.
- `write(path, content)` replaces a file and makes missing directories. The content goes through stdin, so its size and characters do not matter; a refused write reports the shell's error.

### Tasks

Every command is a task, and its output goes to `/tmp/ducktory/tasks/<id>.log` in the Workbench. With `bg: true` the answer comes at once, with the task's id and that path. A foreground call waits for its task. The command moves to the background, still running, when `timeout_sec` passes (default 120), when a prompt arrives (once the command has run for a second), or when the Turn's own time is up. The call then answers with what the command wrote so far.

When a background task ends, the model reads `<background-task id="3" exit-code="0" output="/tmp/ducktory/tasks/3.log"/>` before its next request. If the agent is idle, it starts working on this by itself, also when its last work ended with a cancel, a limit or an error.

Nothing ends a command by time. `session/cancel` kills a foreground command and leaves background tasks running; `session/close` kills them all. A task ends when its command does: a process the command left behind with `&` is not followed, but `task_stop` and `session/close` still end it. When the agent's process ends, its commands keep running in the Workbench. A new process does not know them, and numbers its own tasks after them.

A command started with `bg` or `pty` has an input that stays open for `write_stdin`. Any other command has an empty input, so a program that reads it ends instead of waiting. A write to a closed input is refused. The input of a terminal cannot be closed, so `close` is refused there and nothing is written: `\u0004` (Ctrl-D) at the start of a line ends the input of the program that reads it.

`pty: true` runs the command on a terminal of 120 columns by 30 rows. Its output file holds the text without the control codes: first the lines that scrolled or were cleared off the screen, then the screen as it is now, written at most every 200 ms. A line that wraps stays one line.

Processes are found for a signal by an environment variable their command was tagged with, in `/proc`, so the image needs `sh`, `tr` and `grep`.

### Output and names

An answer of `shell` keeps the first and last 60 KiB of the output and says how much was cut; a long result is cut again for the model, see below. The tools of MCP servers come on top of these; one that has the name of an own tool, or an unusable name, fails the prompt with the reason (the session stays usable), and every page of `tools/list` is read.

## Prompts

`session/prompt` is answered with a `messageId` once the prompt is in the history. `user_message` and `state_update` `running` follow, and `idle` ends the work with the stop reason `end_turn`, `cancelled`, `max_tokens`, `max_turn_requests`, or `error` with the reason. A prompt that cannot be started, for example because the MCP tools cannot be listed, is answered with an error instead.

A prompt that arrives while the agent works is inserted before the next request to the model, and answered then. A running command moves to the background for it, unless the prompt waits for a changed `session/resume` (see below); other tools are not interrupted. If the model has already finished, the same work goes on with that prompt, without an `idle` between. `session/cancel` and `session/close` refuse prompts still waiting. A repeated `idempotencyKey` does not insert a prompt again.

## Background tasks

Every `state_update` carries `background`, the tasks running in the background, `[]` when there are none. A task is announced before it is listed, and its exit status is sent before it leaves the list:

```
terminal_update {"terminalId":"3","command":"ffmpeg -i in.mp4 out.webm"}
state_update    {"state":"running","background":[{"type":"terminal","terminalId":"3"}]}
state_update    {"state":"idle","stopReason":"end_turn","background":[{"type":"terminal","terminalId":"3"}]}
terminal_update {"terminalId":"3","exitStatus":{"exitCode":0}}
state_update    {"state":"idle","background":[]}
state_update    {"state":"running","background":[]}
```

The last line is the agent starting by itself; no `user_message` comes with it.

## Progress and the todo list

While a Turn runs the agent sends standard `session/update`s: `agent_message_chunk` for the model's text as it streams, and a `tool_call_update` when a tool starts (`in_progress`, with the input) and when it ends (`completed` or `failed`, with the output, cut at 8 KiB). Tools of MCP servers are reported the same way.

The agent has Strands' `todo_write` tool, with its reminders, so the model keeps a task list on long work. Each `todo_write` also goes out as an ACP `plan_update`. The list is saved with the session.

## Sessions

`session/new` answers with a session id the agent made up. A process holds one session at a time, and also answers `session/list` and `session/close`.

A session works in the `cwd` of its `session/new` or latest `session/resume`, any absolute path in the Workbench. A `session/resume` of the open session with another `cwd` moves it from its next command on; running commands stay where they are. The agent does not check that the directory exists: if it is missing, the first command fails with Docker's error. `session/list` answers each session's own directory, and leaves out a session saved without one, which can still be resumed.

After every message the agent saves the session (the history, the system prompt and the cost so far) with Strands' `SessionManager`, in the `sessions` folder of `DUCKTORY_DATA_DIR`. In a new process `session/resume` loads that session: the history and the running cost go on where they stopped, and the MCP servers and system prompt of the request apply. A session id that was never saved is refused. A tool call that had no result when the process died gets an error result saying so.

`session/resume` with `replayFrom` `{"type": "start"}` replays the session from the `history` folder of `DUCKTORY_DATA_DIR`; without it nothing is replayed. A `session/resume` of the open session that changes its MCP servers or system prompt applies from the next work, and waiting prompts wait for it.

## Long conversations and retries

Strands' automatic context management keeps the history within the model's context: tool results over about 1,500 tokens are cut to a preview (the model can read the rest with the `retrieve_context` tool), and the oldest messages are summarized once the context is 85 % full. A failed model call (a throttle or a network error) is retried by Strands' default strategy, within the Turn timeout.

## Model and cost

`session/new` offers one `select` option, category `model`, with the configured models; the first is the default. `session/set_config_option` changes it until the first prompt. A value that is not offered is refused.

`session/cancel` asks Strands to cancel the running Turn. A foreground `shell` command or MCP call ends at once (the command is killed), and the work ends with the stop reason `cancelled`. The history keeps the prompt, what was done and a "Cancelled by user" message, so the model knows on the next prompt. If the Turn has not ended 15 seconds after the cancel, the agent stops waiting for it. An error from the model or the timeout is the message of the `error` stop reason (without the API key) and is written to stderr.

After each model call the agent sends `session/update` `usage_update` with `used` (the input tokens of that call), `size` 0 (the context window is not known) and `cost.amount`, the session's running cost in USD, from the model's prices. A model without `input` and `output` prices reports no cost. Token usage is not sent otherwise.

A Turn ends after `DUCKTORY_MAX_MODEL_CALLS` model calls (`max_turn_requests`) or `DUCKTORY_TURN_TIMEOUT_SECONDS` seconds (`error`).

What a failed Turn did stays in the history, followed by the error, so the model knows on the next prompt. The one exception is a request the model refuses (HTTP 400, 413 or 422, or a context that stays too long): keeping it could fail every later prompt the same way, so the history is cut back to before the Turn.

## Environment

| Variable | Meaning |
| --- | --- |
| `DUCKTORY_CONTAINER` | The id of the Workbench's container. |
| `DUCKTORY_API_KEY` | The model API key. |
| `DUCKTORY_BASE_URL` | The OpenAI-compatible API, version included. |
| `DUCKTORY_API` | `responses` (default) or `chat`. |
| `DUCKTORY_MODELS` | JSON: `[{"id": "...", "input": 1.0, "output": 2.0, "cached_read": 0.1, "cached_write": 1.25, "context_window": 128000}]`, prices in USD per million tokens, all optional, and the context size in tokens. |
| `DUCKTORY_DATA_DIR` | The agent's data folder, one per Workbench. It keeps its sessions in `sessions` below it, and what `session/resume` replays, with each session's directory, in `history`. |
| `DUCKTORY_MAX_MODEL_CALLS` | Model calls allowed in one Turn. |
| `DUCKTORY_TURN_TIMEOUT_SECONDS` | Seconds allowed for one Turn. |

The provider sets all of them from its configuration.

## Test

```sh
cargo test -p ducktory-agent
```

The tests run the binary against a scripted OpenAI-compatible server and a scripted ACP client. The test that runs the tools in a real container needs Docker and the `alpine:3` image: `cargo test -p ducktory-agent -- --include-ignored`.
