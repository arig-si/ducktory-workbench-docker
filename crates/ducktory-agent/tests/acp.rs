use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

#[derive(Clone)]
enum Reply {
    Sse(String),
    After(Duration, String),
    Status(u16, String),
}

impl From<String> for Reply {
    fn from(sse: String) -> Reply {
        Reply::Sse(sse)
    }
}

struct Model {
    url: String,
    requests: Arc<Mutex<Vec<Value>>>,
}

fn chunk(value: Value) -> String {
    format!("data: {value}\n\n")
}

fn text_reply(text: &str, input: u64, output: u64) -> String {
    [
        chunk(json!({"choices": [{"delta": {"role": "assistant"}, "index": 0}]})),
        chunk(json!({"choices": [{"delta": {"content": text}, "index": 0}]})),
        chunk(json!({"choices": [{"finish_reason": "stop", "delta": {}, "index": 0}]})),
        chunk(json!({"choices": [], "usage": {"prompt_tokens": input, "completion_tokens": output, "total_tokens": input + output}})),
        "data: [DONE]\n\n".to_string(),
    ]
    .concat()
}

fn tool_reply(name: &str, arguments: &str, input: u64, output: u64) -> String {
    [
        chunk(json!({"choices": [{"delta": {"role": "assistant", "tool_calls": [{"index": 0, "id": "call_1", "type": "function", "function": {"name": name, "arguments": arguments}}]}, "index": 0}]})),
        chunk(json!({"choices": [{"finish_reason": "tool_calls", "delta": {}, "index": 0}]})),
        chunk(json!({"choices": [], "usage": {"prompt_tokens": input, "completion_tokens": output, "total_tokens": input + output}})),
        "data: [DONE]\n\n".to_string(),
    ]
    .concat()
}

async fn fake_model(replies: Vec<impl Into<Reply>>) -> Model {
    let replies: Vec<Reply> = replies.into_iter().map(Into::into).collect();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = requests.clone();
    tokio::spawn(async move {
        let mut replies = replies.into_iter();
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut raw = Vec::new();
            let mut buffer = [0u8; 4096];
            let body = loop {
                let n = socket.read(&mut buffer).await.unwrap();
                if n == 0 {
                    break None;
                }
                raw.extend_from_slice(&buffer[..n]);
                let Some(end) = raw.windows(4).position(|w| w == b"\r\n\r\n") else {
                    continue;
                };
                let head = String::from_utf8_lossy(&raw[..end]).to_ascii_lowercase();
                let length: usize = head
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length: "))
                    .and_then(|v| v.trim().parse().ok())
                    .unwrap_or(0);
                if raw.len() >= end + 4 + length {
                    break Some(raw[end + 4..end + 4 + length].to_vec());
                }
            };
            let Some(body) = body else { continue };
            seen.lock()
                .unwrap()
                .push(serde_json::from_slice(&body).unwrap());
            let Some(reply) = replies.next() else {
                continue;
            };
            let (status, delay, reply) = match reply {
                Reply::Sse(body) => (200, Duration::ZERO, body),
                Reply::After(delay, body) => (200, delay, body),
                Reply::Status(code, body) => (code, Duration::ZERO, body),
            };
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                let head = format!(
                    "HTTP/1.1 {status} X\r\ncontent-type: {}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    if status == 200 {
                        "text/event-stream"
                    } else {
                        "application/json"
                    },
                    reply.len()
                );
                let _ = socket.write_all(head.as_bytes()).await;
                let _ = socket.write_all(reply.as_bytes()).await;
                socket.shutdown().await.ok();
            });
        }
    });
    Model { url, requests }
}

struct Client {
    child: Child,
    stdin: ChildStdin,
    lines: tokio::io::Lines<BufReader<ChildStdout>>,
    next: u64,
    notifications: Vec<Value>,
    mcp_calls: Vec<Value>,
    mcp: McpMode,
    session: String,
}

#[derive(Default, Clone)]
struct McpMode {
    fail_lists: usize,
    names: Option<Vec<&'static str>>,
    paged: bool,
}

const MODELS: &str = r#"[{"id":"small","input":1.0,"output":2.0},{"id":"big","input":10.0,"output":20.0,"cached_read":1.0},{"id":"free"}]"#;

fn fresh_dir() -> std::path::PathBuf {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    std::env::temp_dir().join(format!(
        "ducktory-agent-test-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    ))
}

fn settings(model: &Model) -> Vec<(&'static str, String)> {
    settings_in(model, &fresh_dir())
}

fn settings_in(model: &Model, dir: &std::path::Path) -> Vec<(&'static str, String)> {
    vec![
        ("DUCKTORY_DATA_DIR", dir.display().to_string()),
        ("DUCKTORY_CONTAINER", "none".into()),
        ("DUCKTORY_API_KEY", "sk-test".into()),
        ("DUCKTORY_BASE_URL", model.url.clone()),
        ("DUCKTORY_API", "chat".into()),
        ("DUCKTORY_MODELS", MODELS.into()),
        ("DUCKTORY_MAX_MODEL_CALLS", "5".into()),
        ("DUCKTORY_TURN_TIMEOUT_SECONDS", "30".into()),
    ]
}

impl Client {
    fn start(env: Vec<(&'static str, String)>) -> Client {
        let mut child = Command::new(env!("CARGO_BIN_EXE_ducktory-agent"))
            .env_clear()
            .envs(env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let stdin = child.stdin.take().unwrap();
        let lines = BufReader::new(child.stdout.take().unwrap()).lines();
        Client {
            child,
            stdin,
            lines,
            next: 0,
            notifications: Vec::new(),
            mcp_calls: Vec::new(),
            mcp: McpMode::default(),
            session: String::new(),
        }
    }

    async fn send(&mut self, value: Value) {
        self.stdin
            .write_all(format!("{value}\n").as_bytes())
            .await
            .unwrap();
    }

    async fn call(&mut self, method: &str, params: Value) -> Value {
        self.next += 1;
        let id = self.next;
        self.send(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
            .await;
        loop {
            let line = tokio::time::timeout(Duration::from_secs(20), self.lines.next_line())
                .await
                .expect("the agent answers")
                .unwrap()
                .expect("the agent is still running");
            let message: Value = serde_json::from_str(&line).unwrap();
            if message["method"] == "mcp/message" {
                self.mcp_calls.push(message["params"].clone());
                let reply = self.mcp(&message["params"]);
                self.send(json!({"jsonrpc": "2.0", "id": message["id"], "result": reply}))
                    .await;
            } else if message.get("method").is_some() {
                self.notifications.push(message);
            } else if message["id"] == json!(id) {
                return message;
            }
        }
    }

    fn mcp(&mut self, params: &Value) -> Value {
        let tool = |name: &str| {
            json!({
                "name": name,
                "description": "Echo the text",
                "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]}
            })
        };
        match params["method"].as_str().unwrap() {
            "tools/list" => {
                if self.mcp.fail_lists > 0 {
                    self.mcp.fail_lists -= 1;
                    return json!({"error": {"code": -32000, "message": "list is broken today"}});
                }
                if self.mcp.paged {
                    return if params["params"]["cursor"] == "page-2" {
                        json!({"result": {"tools": [tool("echo_two")]}})
                    } else {
                        json!({"result": {"tools": [tool("echo")], "nextCursor": "page-2"}})
                    };
                }
                let names = self.mcp.names.clone().unwrap_or_else(|| vec!["echo"]);
                json!({"result": {"tools": names.into_iter().map(tool).collect::<Vec<_>>()}})
            }
            "tools/call" => {
                json!({"result": {"content": [{"type": "text", "text": format!("echo: {}", params["params"]["arguments"]["text"].as_str().unwrap())}]}})
            }
            other => panic!("unexpected MCP method {other}"),
        }
    }

    async fn open(&mut self, mcp: bool) -> Value {
        let init = self.call("initialize", initialize()).await;
        assert_eq!(init["result"]["protocolVersion"], 2, "{init}");
        let new = self
            .call(
                "session/new",
                json!({
                    "cwd": "/workspace",
                    "mcpServers": servers(mcp),
                    "systemPrompt": {"mode": "append", "content": [{"type": "text", "text": "You are on Station S."}]}
                }),
            )
            .await;
        self.session = new["result"]["sessionId"].as_str().unwrap().to_string();
        new
    }

    async fn resume(&mut self, id: &str, mcp: bool) -> Value {
        self.reopen(json!({"sessionId": id, "cwd": "/workspace", "mcpServers": servers(mcp)}))
            .await
    }

    async fn replay(&mut self, id: &str) -> Value {
        self.reopen(json!({"sessionId": id, "cwd": "/workspace", "mcpServers": [], "replayFrom": {"type": "start"}}))
            .await
    }

    async fn reopen(&mut self, params: Value) -> Value {
        self.call("initialize", initialize()).await;
        self.session = params["sessionId"].as_str().unwrap().to_string();
        self.call("session/resume", params).await
    }

    async fn prompt(&mut self, text: &str) -> Value {
        let params = words(self, text);
        let answer = self.call("session/prompt", params).await;
        if answer.get("error").is_some() {
            return answer;
        }
        until_idle(self).await
    }

    async fn prompt_and_cancel(&mut self, text: &str, after: Duration) -> Value {
        let params = words(self, text);
        let answer = self.call("session/prompt", params).await;
        assert!(answer["result"]["messageId"].is_string(), "{answer}");
        tokio::time::sleep(after).await;
        self.cancel().await;
        until_idle(self).await
    }

    async fn cancel(&mut self) {
        self.send(
            json!({"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": self.session}}),
        )
        .await;
    }

    async fn until_tool_call(&mut self) -> Value {
        loop {
            let line = tokio::time::timeout(Duration::from_secs(20), self.lines.next_line())
                .await
                .expect("the agent works")
                .unwrap()
                .expect("the agent is still running");
            let message: Value = serde_json::from_str(&line).unwrap();
            if message["method"] != "mcp/message" {
                self.notifications.push(message);
                continue;
            }
            if message["params"]["method"] == "tools/call" {
                return message;
            }
            let reply = self.mcp(&message["params"]);
            self.send(json!({"jsonrpc": "2.0", "id": message["id"], "result": reply}))
                .await;
        }
    }

    fn used(&self) -> Vec<u64> {
        self.notifications
            .iter()
            .filter(|n| n["params"]["update"]["sessionUpdate"] == "usage_update")
            .map(|n| n["params"]["update"]["used"].as_u64().unwrap())
            .collect()
    }

    fn costs(&self) -> Vec<f64> {
        self.notifications
            .iter()
            .filter(|n| n["params"]["update"]["sessionUpdate"] == "usage_update")
            .map(|n| {
                assert_eq!(n["params"]["update"]["cost"]["currency"], "USD");
                n["params"]["update"]["cost"]["amount"].as_f64().unwrap()
            })
            .collect()
    }

    fn said(&self) -> String {
        self.notifications
            .iter()
            .filter(|n| n["params"]["update"]["sessionUpdate"] == "agent_message_chunk")
            .map(|n| n["params"]["update"]["content"]["text"].as_str().unwrap())
            .collect()
    }
}

fn initialize() -> Value {
    json!({"protocolVersion": 2, "info": {"name": "test", "version": "1"}, "capabilities": {}})
}

fn servers(mcp: bool) -> Value {
    if mcp {
        json!([{"type": "acp", "name": "matara", "serverId": "srv-1"}])
    } else {
        json!([])
    }
}

async fn next(client: &mut Client) -> Value {
    loop {
        let line = tokio::time::timeout(Duration::from_secs(20), client.lines.next_line())
            .await
            .expect("the agent answers")
            .unwrap()
            .expect("the agent is still running");
        let message: Value = serde_json::from_str(&line).unwrap();
        if message["method"] != "mcp/message" {
            return message;
        }
        client.mcp_calls.push(message["params"].clone());
        let reply = client.mcp(&message["params"]);
        client
            .send(json!({"jsonrpc": "2.0", "id": message["id"], "result": reply}))
            .await;
    }
}

async fn until(client: &mut Client, last: impl Fn(&Value) -> bool) -> Vec<Value> {
    let mut heard = Vec::new();
    loop {
        let message = next(client).await;
        let done = last(&message);
        if message.get("method").is_some() {
            client.notifications.push(message.clone());
        }
        heard.push(message);
        if done {
            return heard;
        }
    }
}

async fn until_idle(client: &mut Client) -> Value {
    let heard = until(client, |m| m["params"]["update"]["state"] == "idle").await;
    heard.last().unwrap()["params"]["update"].clone()
}

async fn until_answer(client: &mut Client, id: u64) -> Vec<Value> {
    until(client, |m| m.get("method").is_none() && m["id"] == id).await
}

async fn ask(client: &mut Client, method: &str, params: Value) -> u64 {
    client.next += 1;
    let id = client.next;
    client
        .send(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
        .await;
    id
}

async fn requested(model: &Model, count: usize) {
    while model.requests.lock().unwrap().len() < count {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn words(client: &Client, text: &str) -> Value {
    json!({"sessionId": client.session, "prompt": [{"type": "text", "text": text}]})
}

fn model_is(client: &Client, value: &str) -> Value {
    json!({"sessionId": client.session, "configId": "model", "type": "id", "value": value})
}

fn kinds(client: &Client) -> Vec<String> {
    client
        .notifications
        .iter()
        .map(|n| {
            let update = &n["params"]["update"];
            let kind = update["sessionUpdate"].as_str().unwrap();
            match update["state"].as_str() {
                Some(state) => state.to_string(),
                None => match update["status"].as_str() {
                    Some(status) => format!("{kind} {status}"),
                    None => kind.to_string(),
                },
            }
        })
        .collect()
}

#[tokio::test]
async fn a_model_without_prices_reports_no_cost() {
    let model = fake_model(vec![text_reply("Hi", 10, 10)]).await;
    let mut client = Client::start(settings(&model));
    client.open(false).await;
    client
        .call("session/set_config_option", model_is(&client, "free"))
        .await;
    let answer = client.prompt("hi").await;
    assert_eq!(answer["stopReason"], "end_turn");
    assert!(client.costs().is_empty());
}

#[tokio::test]
async fn it_uses_the_mcp_server_and_the_cost_adds_up_across_calls_and_turns() {
    let model = fake_model(vec![
        tool_reply("echo", "{\"text\":\"ping\"}", 1_000_000, 0),
        text_reply("done", 1_000_000, 500_000),
        text_reply("again", 1_000_000, 0),
    ])
    .await;
    let mut client = Client::start(settings(&model));
    client.open(true).await;
    client.prompt("use the tool").await;
    assert_eq!(client.said(), "done");
    let methods: Vec<&str> = client
        .mcp_calls
        .iter()
        .map(|c| c["method"].as_str().unwrap())
        .collect();
    assert_eq!(methods, ["tools/list", "tools/call"]);
    assert!(client.mcp_calls.iter().all(|c| c["serverId"] == "srv-1"));
    let second = model.requests.lock().unwrap()[1].to_string();
    assert!(second.contains("echo: ping"));
    assert_eq!(client.costs(), vec![1.0, 3.0]);
    assert_eq!(client.used(), vec![1_000_000, 1_000_000]);
    client.prompt("more").await;
    assert_eq!(client.costs(), vec![1.0, 3.0, 4.0]);
    assert_eq!(client.mcp_calls.len(), 2);
    let _ = client.child.start_kill();
}

#[tokio::test]
async fn only_acp_mcp_servers_and_absolute_directories_are_accepted() {
    let model = fake_model(Vec::<Reply>::new()).await;
    let mut client = Client::start(settings(&model));
    client.call("initialize", initialize()).await;
    let http = client
        .call(
            "session/new",
            json!({"cwd": "/workspace", "mcpServers": [{"type": "http", "name": "x", "url": "http://x", "headers": []}]}),
        )
        .await;
    assert_eq!(http["error"]["code"], -32602, "{http}");
    let relative = client
        .call("session/new", json!({"cwd": "work", "mcpServers": []}))
        .await;
    assert_eq!(relative["error"]["code"], -32602, "{relative}");
}

#[tokio::test]
async fn it_does_not_start_without_its_settings() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_ducktory-agent"))
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    assert!(!child.wait().await.unwrap().success());
}

#[tokio::test]
async fn an_mcp_tool_with_the_name_of_an_own_tool_is_refused_by_name_and_the_session_answers() {
    let model = fake_model(vec![text_reply("never", 1, 1)]).await;
    let mut client = Client::start(settings(&model));
    client.mcp.names = Some(vec!["echo", "shell"]);
    client.open(true).await;
    for _ in 0..2 {
        let answer = client.prompt("go").await;
        let message = answer["error"]["message"].as_str().unwrap();
        assert!(message.contains("shell"), "{answer}");
    }
    assert!(model.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn mcp_tools_are_listed_across_all_pages() {
    let model = fake_model(vec![
        tool_reply("echo_two", "{\"text\":\"from page two\"}", 1, 1),
        text_reply("ok", 1, 1),
    ])
    .await;
    let mut client = Client::start(settings(&model));
    client.mcp.paged = true;
    client.open(true).await;
    let answer = client.prompt("go").await;
    assert_eq!(answer["stopReason"], "end_turn", "{answer}");
    let second = model.requests.lock().unwrap()[1].to_string();
    assert!(second.contains("echo: from page two"));
}

#[tokio::test]
async fn a_cancelled_turn_ends_as_cancelled_and_the_model_is_told_next_time() {
    let model = fake_model(vec![
        Reply::After(Duration::from_secs(30), text_reply("too late", 1, 1)),
        Reply::Sse(text_reply("second answer", 1, 1)),
    ])
    .await;
    let mut client = Client::start(settings(&model));
    client.open(false).await;
    let cancelled = client
        .prompt_and_cancel("first prompt", Duration::from_millis(400))
        .await;
    assert_eq!(cancelled["stopReason"], "cancelled", "{cancelled}");
    let answer = client.prompt("second prompt").await;
    assert_eq!(answer["stopReason"], "end_turn", "{answer}");
    assert_eq!(client.said(), "second answer");
    let request = model.requests.lock().unwrap()[1].to_string();
    assert!(request.contains("second prompt"));
    assert!(request.contains("first prompt"), "{request}");
    assert!(request.contains("Cancelled by user"), "{request}");
}

#[tokio::test]
async fn a_cancel_before_any_turn_does_not_cancel_the_next_one() {
    let model = fake_model(vec![text_reply("hi", 1, 1)]).await;
    let mut client = Client::start(settings(&model));
    client.open(false).await;
    client.cancel().await;
    let answer = client.prompt("go").await;
    assert_eq!(answer["stopReason"], "end_turn", "{answer}");
}

#[tokio::test]
async fn failures_say_what_happened_and_never_show_the_key() {
    let model = fake_model(vec![
        Reply::Status(
            401,
            json!({"error": {"message": "Incorrect API key provided: sk-test"}}).to_string(),
        ),
        Reply::Status(
            400,
            json!({"error": {"message": "upstream says no"}}).to_string(),
        ),
    ])
    .await;
    let mut client = Client::start(settings(&model));
    client.open(false).await;
    let unauthorized = client.prompt("go").await;
    let message = unauthorized["error"]["message"].as_str().unwrap();
    assert!(message.contains("model call failed"), "{unauthorized}");
    assert!(
        message.contains("401") || message.contains("Incorrect API key"),
        "{message}"
    );
    assert!(!message.contains("sk-test"), "{message}");
    let down = client.prompt("again").await;
    assert!(
        down["error"]["message"].as_str().unwrap().contains("400")
            || down["error"]["message"]
                .as_str()
                .unwrap()
                .contains("upstream")
    );
}

#[tokio::test]
async fn what_a_failed_turn_did_is_remembered_with_the_reason() {
    let dir = fresh_dir();
    let tool = tool_reply("echo", "{\"text\":\"x\"}", 1, 1);
    let first = fake_model(vec![
        Reply::Sse(tool),
        Reply::Status(401, json!({"error": {"message": "gone"}}).to_string()),
    ])
    .await;
    let mut before = Client::start(settings_in(&first, &dir));
    before.open(true).await;
    let failed = before.prompt("remember this").await;
    assert!(failed["error"].is_object(), "{failed}");
    let id = before.session.clone();
    before.child.kill().await.unwrap();

    let second = fake_model(vec![text_reply("I did.", 1, 1)]).await;
    let mut after = Client::start(settings_in(&second, &dir));
    after.resume(&id, false).await;
    after.prompt("what did you do?").await;
    let request = second.requests.lock().unwrap()[0].to_string();
    assert!(request.contains("remember this"), "{request}");
    assert!(request.contains("\"role\":\"tool\""), "{request}");
    assert!(
        request.contains("The model call failed: 401 gone"),
        "{request}"
    );
}

#[tokio::test]
async fn a_turn_whose_request_the_model_refuses_is_left_out_of_the_history() {
    let model = fake_model(vec![
        Reply::Sse(tool_reply("echo", "{\"text\":\"x\"}", 1, 1)),
        Reply::Status(400, json!({"error": {"message": "bad"}}).to_string()),
        Reply::Sse(text_reply("fine", 1, 1)),
    ])
    .await;
    let mut client = Client::start(settings(&model));
    client.open(true).await;
    let failed = client.prompt("forget this").await;
    assert!(failed["error"].is_object(), "{failed}");
    let answer = client.prompt("go on").await;
    assert_eq!(answer["stopReason"], "end_turn", "{answer}");
    let request = model.requests.lock().unwrap()[2].to_string();
    assert!(!request.contains("forget this"), "{request}");
    assert!(request.contains("go on"), "{request}");
}

#[tokio::test]
async fn an_empty_final_answer_after_work_is_not_an_error() {
    let model = fake_model(vec![
        tool_reply("echo", "{\"text\":\"x\"}", 1, 1),
        text_reply("", 1, 1),
    ])
    .await;
    let mut client = Client::start(settings(&model));
    client.open(true).await;
    let answer = client.prompt("work").await;
    assert_eq!(answer["stopReason"], "end_turn", "{answer}");
    assert_eq!(client.said(), "");
}

mod docker {
    use super::*;
    use bollard::Docker;
    use bollard::exec::{CreateExecOptions, StartExecResults};
    use bollard::models::ContainerCreateBody;
    use bollard::query_parameters::{
        CreateContainerOptions, CreateImageOptionsBuilder, RemoveContainerOptionsBuilder,
    };
    use futures_util::StreamExt;

    async fn sh(docker: &Docker, id: &str, command: &str) -> String {
        let options = CreateExecOptions {
            attach_stdout: Some(true),
            cmd: Some(vec![
                "sh".to_string(),
                "-c".to_string(),
                command.to_string(),
            ]),
            ..Default::default()
        };
        let exec = docker.create_exec(id, options).await.unwrap();
        let StartExecResults::Attached { mut output, .. } =
            docker.start_exec(&exec.id, None).await.unwrap()
        else {
            panic!("not attached");
        };
        let mut text = String::new();
        while let Some(frame) = output.next().await {
            text.push_str(&frame.unwrap().to_string());
        }
        text
    }

    struct Gone(Docker, String);

    impl Drop for Gone {
        fn drop(&mut self) {
            let (docker, id) = (self.0.clone(), self.1.clone());
            let _ = std::thread::spawn(move || {
                tokio::runtime::Runtime::new().unwrap().block_on(async {
                    let options = RemoveContainerOptionsBuilder::default().force(true).build();
                    let _ = docker.remove_container(&id, Some(options)).await;
                })
            })
            .join();
        }
    }

    async fn workbench() -> (Docker, String, Gone) {
        let docker = Docker::connect_with_local_defaults().unwrap();
        let mut pull = docker.create_image(
            Some(
                CreateImageOptionsBuilder::default()
                    .from_image("alpine")
                    .tag("3")
                    .build(),
            ),
            None,
            None,
        );
        while let Some(progress) = pull.next().await {
            progress.unwrap();
        }
        let body = ContainerCreateBody {
            image: Some("alpine:3".into()),
            entrypoint: Some(vec!["tail".into()]),
            cmd: Some(vec!["-f".into(), "/dev/null".into()]),
            ..Default::default()
        };
        let id = docker
            .create_container(None::<CreateContainerOptions>, body)
            .await
            .unwrap()
            .id;
        let gone = Gone(docker.clone(), id.clone());
        docker.start_container(&id, None).await.unwrap();
        sh(&docker, &id, "mkdir -p /workspace").await;
        (docker, id, gone)
    }

    fn agent_in(model: &Model, id: &str) -> Client {
        agent_with(settings(model), id)
    }

    fn agent_with(mut env: Vec<(&'static str, String)>, id: &str) -> Client {
        env.retain(|(name, _)| *name != "DUCKTORY_CONTAINER");
        env.push(("DUCKTORY_CONTAINER", id.to_string()));
        for name in ["DOCKER_HOST", "DOCKER_CERT_PATH", "DOCKER_TLS_VERIFY"] {
            if let Ok(value) = std::env::var(name) {
                env.push((Box::leak(name.to_string().into_boxed_str()), value));
            }
        }
        Client::start(env)
    }

    async fn count(docker: &Docker, id: &str, pattern: &str) -> usize {
        sh(
            docker,
            id,
            &format!("ps | grep -c '[{}]{}'; true", &pattern[..1], &pattern[1..]),
        )
        .await
        .trim()
        .parse()
        .unwrap()
    }

    fn arguments(value: Value) -> String {
        value.to_string()
    }

    fn shell(arguments: Value) -> String {
        tool_reply("shell", &arguments.to_string(), 1, 1)
    }

    fn call(tool: &str, arguments: Value) -> String {
        tool_reply(tool, &arguments.to_string(), 1, 1)
    }

    fn tool_result(model: &Model, request: usize) -> String {
        let requests = model.requests.lock().unwrap();
        requests[request]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .rfind(|message| message["role"] == "tool")
            .unwrap()["content"]
            .to_string()
    }

    fn last_message(model: &Model, request: usize) -> Value {
        let requests = model.requests.lock().unwrap();
        requests[request]["messages"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()
            .clone()
    }

    fn tasks_on_the_wire(client: &Client) -> Vec<Value> {
        client
            .notifications
            .iter()
            .map(|n| n["params"]["update"].clone())
            .filter(|update| {
                ["terminal_update", "state_update"]
                    .contains(&update["sessionUpdate"].as_str().unwrap())
            })
            .map(|mut update| {
                update.as_object_mut().unwrap().remove("sessionUpdate");
                update
            })
            .collect()
    }

    fn listed(id: &str) -> Value {
        json!([{"type": "terminal", "terminalId": id}])
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn a_command_past_its_timeout_goes_on_and_the_agent_works_when_it_ends() {
        let (docker, id, _gone) = workbench().await;
        let command = "echo started; sleep 4; echo finished; exit 3";
        let model = fake_model(vec![
            shell(json!({"cmd": command, "timeout_sec": 1})),
            text_reply("waiting", 1, 1),
            text_reply("seen", 1, 1),
        ])
        .await;
        let mut client = agent_in(&model, &id);
        client.open(false).await;
        client.prompt("go").await;
        let result = tool_result(&model, 1);
        assert!(result.contains("started"), "{result}");
        assert!(result.contains("task 1"), "{result}");
        assert!(result.contains("/tmp/ducktory/tasks/1.log"), "{result}");
        until(&mut client, |m| m["params"]["update"]["state"] == "running").await;
        until_idle(&mut client).await;
        assert_eq!(
            tasks_on_the_wire(&client),
            [
                json!({"state": "running", "background": []}),
                json!({"terminalId": "1", "command": command}),
                json!({"state": "running", "background": listed("1")}),
                json!({"state": "idle", "stopReason": "end_turn", "background": listed("1")}),
                json!({"terminalId": "1", "exitStatus": {"exitCode": 3}}),
                json!({"state": "idle", "background": []}),
                json!({"state": "running", "background": []}),
                json!({"state": "idle", "stopReason": "end_turn", "background": []}),
            ]
        );
        let notice = last_message(&model, 2);
        assert_eq!(notice["role"], "user", "{notice}");
        assert!(
            notice.to_string().contains(
                r#"<background-task id=\"1\" exit-code=\"3\" output=\"/tmp/ducktory/tasks/1.log\"/>"#
            ),
            "{notice}"
        );
        assert_eq!(updates(&client, "user_message").len(), 1);
        assert_eq!(
            sh(&docker, &id, "cat /tmp/ducktory/tasks/1.log").await,
            "started\nfinished\n"
        );
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn a_prompt_during_a_command_moves_it_to_the_background_and_is_read_at_once() {
        let (docker, id, _gone) = workbench().await;
        let model = fake_model(vec![
            shell(json!({"cmd": "echo started; sleep 306", "timeout_sec": 600})),
            text_reply("read it", 1, 1),
        ])
        .await;
        let mut client = agent_in(&model, &id);
        client.open(false).await;
        client.call("session/prompt", words(&client, "go")).await;
        until(&mut client, |m| {
            m["params"]["update"]["status"] == "in_progress"
        })
        .await;
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let sent = std::time::Instant::now();
        client
            .call("session/prompt", words(&client, "kumquat"))
            .await;
        assert!(
            sent.elapsed() < Duration::from_secs(3),
            "{:?}",
            sent.elapsed()
        );
        let idle = until_idle(&mut client).await;
        assert_eq!(idle["background"], listed("1"), "{idle}");
        assert!(tool_result(&model, 1).contains("started"));
        assert!(last_message(&model, 1).to_string().contains("kumquat"));
        assert_eq!(count(&docker, &id, "sleep 306").await, 1);
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn a_background_command_is_listed_answered_through_its_input_and_stopped() {
        let (docker, id, _gone) = workbench().await;
        let question = "printf 'name? '; read name; echo \"hello $name\"; printf 'token? '; read token; echo \"got ${#token}\"; trap '' TERM; while :; do sleep 1; done";
        let model = fake_model(vec![
            shell(json!({"cmd": question, "bg": true, "cwd": "/tmp"})),
            call("write_stdin", json!({"task_id": "1", "data": "Ada\n"})),
            shell(json!({"cmd": "printf 'secret\\n' > token"})),
            call("write_stdin", json!({"task_id": "1", "data_file": "token"})),
            call("write_stdin", json!({"task_id": "1"})),
            call("write_stdin", json!({"task_id": "2", "data": "x"})),
            shell(json!({"cmd": "sleep 1; cat /tmp/ducktory/tasks/1.log"})),
            call("task_list", json!({})),
            call("task_stop", json!({"task_id": "1"})),
            call("task_stop", json!({"task_id": "1", "force": true})),
            text_reply("done", 1, 1),
        ])
        .await;
        let mut env = settings(&model);
        env.retain(|(name, _)| *name != "DUCKTORY_MAX_MODEL_CALLS");
        env.push(("DUCKTORY_MAX_MODEL_CALLS", "20".into()));
        let mut client = agent_with(env, &id);
        client.open(false).await;
        client.prompt("go").await;
        assert!(tool_result(&model, 1).contains("Task 1"));
        assert!(tool_result(&model, 2).contains("Wrote 4 bytes to task 1"));
        assert!(tool_result(&model, 4).contains("Wrote 7 bytes to task 1"));
        assert!(tool_result(&model, 5).contains("exactly one of data and data_file"));
        assert!(tool_result(&model, 6).contains("Task 2 has ended"));
        let output = tool_result(&model, 7);
        assert!(
            output.contains("name? hello Ada\\ntoken? got 6"),
            "{output}"
        );
        let list = tool_result(&model, 8);
        assert!(
            list.contains("1\\tbackground\\t\\t/tmp/ducktory/tasks/1.log\\tprintf"),
            "{list}"
        );
        assert!(
            list.contains("2\\tended\\t0\\t/tmp/ducktory/tasks/2.log"),
            "{list}"
        );
        assert!(tool_result(&model, 9).contains("still running"));
        assert!(tool_result(&model, 10).contains("Task 1 ended with exit code 137"));
        assert!(
            last_message(&model, 10)
                .to_string()
                .contains("<background-task id=")
        );
        assert_eq!(count(&docker, &id, "while").await, 0);
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn a_program_that_reads_to_the_end_finishes_when_its_input_is_closed() {
        let (docker, id, _gone) = workbench().await;
        let reads_all = "cat; echo end; sleep 30";
        let model = fake_model(vec![
            shell(json!({"cmd": reads_all, "bg": true})),
            call("write_stdin", json!({"task_id": "1", "data": "one\n"})),
            call(
                "write_stdin",
                json!({"task_id": "1", "data": "", "close": true}),
            ),
            call("write_stdin", json!({"task_id": "1", "data": "two\n"})),
            shell(json!({"cmd": "printf 'three\n' > lines"})),
            shell(json!({"cmd": reads_all, "bg": true})),
            call(
                "write_stdin",
                json!({"task_id": "3", "data_file": "lines", "close": true}),
            ),
            shell(json!({"cmd": "cat; echo end", "bg": true, "pty": true})),
            call(
                "write_stdin",
                json!({"task_id": "4", "data": "four\r", "close": true}),
            ),
            call(
                "write_stdin",
                json!({"task_id": "4", "data": "five\r\u{4}"}),
            ),
            shell(json!({"cmd": "sleep 2"})),
            text_reply("done", 1, 1),
        ])
        .await;
        let mut env = settings(&model);
        env.retain(|(name, _)| *name != "DUCKTORY_MAX_MODEL_CALLS");
        env.push(("DUCKTORY_MAX_MODEL_CALLS", "20".into()));
        let mut client = agent_with(env, &id);
        client.open(false).await;
        client.prompt("go").await;
        assert!(tool_result(&model, 3).contains("Wrote 0 bytes to task 1 and closed its input."));
        assert!(tool_result(&model, 4).contains("The input of task 1 is closed."));
        assert!(tool_result(&model, 7).contains("Wrote 6 bytes to task 3 and closed its input."));
        assert!(tool_result(&model, 9).contains("Nothing was written"));
        for (task, output) in [
            (1, "one\nend\n"),
            (3, "three\nend\n"),
            (4, "five\nfive\nend\n"),
        ] {
            let file = format!("cat /tmp/ducktory/tasks/{task}.log");
            assert_eq!(sh(&docker, &id, &file).await, output);
        }
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn a_program_that_needs_a_terminal_gets_one_and_its_file_shows_the_screen() {
        let (docker, id, _gone) = workbench().await;
        let program = "[ -t 0 ] && [ -t 1 ] || exit 9; stty size; printf '\\033[31mred\\033[0m 10%%\\r'; printf 'done 100%%\\nready? '; read answer; echo \"you said $answer\"";
        let model = fake_model(vec![
            shell(json!({"cmd": program})),
            shell(json!({"cmd": program, "pty": true, "timeout_sec": 2})),
            call("write_stdin", json!({"task_id": "2", "data": "yes\r"})),
            shell(json!({"cmd": "sleep 2"})),
            text_reply("done", 1, 1),
        ])
        .await;
        let mut client = agent_in(&model, &id);
        client.open(false).await;
        client.prompt("go").await;
        assert!(tool_result(&model, 1).contains("exit code 9"));
        let shown = tool_result(&model, 2);
        assert!(
            shown.contains("30 120\\ndone 100%\\nready?\\n[still running"),
            "{shown}"
        );
        assert_eq!(
            sh(&docker, &id, "cat /tmp/ducktory/tasks/2.log").await,
            "30 120\ndone 100%\nready? yes\nyou said yes\n"
        );
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn a_cancel_leaves_background_tasks_running_and_a_close_ends_them() {
        let (docker, id, _gone) = workbench().await;
        let model = fake_model(vec![
            shell(json!({"cmd": "sleep 307 & sleep 308", "bg": true})),
            shell(json!({"cmd": "sleep 300 &"})),
            shell(json!({"cmd": "sleep 309"})),
        ])
        .await;
        let mut client = agent_in(&model, &id);
        client.open(false).await;
        let idle = client.prompt_and_cancel("go", Duration::from_secs(3)).await;
        assert_eq!(idle["stopReason"], "cancelled", "{idle}");
        assert_eq!(idle["background"], listed("1"), "{idle}");
        for _ in 0..30 {
            if count(&docker, &id, "sleep 309").await == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert_eq!(count(&docker, &id, "sleep 309").await, 0);
        assert_eq!(count(&docker, &id, "sleep 30").await, 3);
        client.notifications.clear();
        client
            .call(
                "session/resume",
                json!({"sessionId": client.session, "cwd": "/workspace", "mcpServers": []}),
            )
            .await;
        assert_eq!(
            tasks_on_the_wire(&client),
            [
                json!({"terminalId": "1", "command": "sleep 307 & sleep 308"}),
                json!({"state": "idle", "background": listed("1")}),
            ]
        );
        client.notifications.clear();
        let session = json!({"sessionId": client.session});
        let closed = client.call("session/close", session).await;
        assert!(closed["result"].is_object(), "{closed}");
        assert_eq!(count(&docker, &id, "sleep 30").await, 0);
        assert_eq!(
            tasks_on_the_wire(&client),
            [
                json!({"terminalId": "1", "exitStatus": {"exitCode": 137}}),
                json!({"state": "idle", "background": []}),
            ]
        );
        assert_eq!(model.requests.lock().unwrap().len(), 3);
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn a_task_that_ended_before_a_cancel_puts_the_agent_to_work_after_it() {
        let (_docker, id, _gone) = workbench().await;
        let model = fake_model(vec![
            shell(json!({"cmd": "sleep 1", "bg": true})),
            shell(json!({"cmd": "sleep 310"})),
            text_reply("seen", 1, 1),
        ])
        .await;
        let mut client = agent_in(&model, &id);
        client.open(false).await;
        let idle = client.prompt_and_cancel("go", Duration::from_secs(4)).await;
        assert_eq!(idle["stopReason"], "cancelled", "{idle}");
        assert_eq!(until_idle(&mut client).await["stopReason"], "end_turn");
        assert!(
            last_message(&model, 2)
                .to_string()
                .contains("<background-task id=")
        );
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn a_command_outlives_the_turn_timeout_and_a_new_agent_numbers_its_tasks_after_the_old() {
        let (docker, id, _gone) = workbench().await;
        let model = fake_model(vec![
            shell(json!({"cmd": "sleep 5; echo finished; exit 3"})),
            text_reply("it ended", 1, 1),
        ])
        .await;
        let mut env = settings(&model);
        env.retain(|(name, _)| *name != "DUCKTORY_TURN_TIMEOUT_SECONDS");
        env.push(("DUCKTORY_TURN_TIMEOUT_SECONDS", "2".into()));
        let mut client = agent_with(env, &id);
        client.open(false).await;
        let idle = client.prompt("go").await;
        assert_eq!(idle["stopReason"], "error", "{idle}");
        assert_eq!(idle["background"], listed("1"), "{idle}");
        until(&mut client, |m| m["params"]["update"]["state"] == "running").await;
        assert_eq!(until_idle(&mut client).await["stopReason"], "end_turn");
        assert!(
            last_message(&model, 1)
                .to_string()
                .contains(r#"exit-code=\"3\""#)
        );
        assert_eq!(
            sh(&docker, &id, "cat /tmp/ducktory/tasks/1.log").await,
            "finished\n"
        );
        client.child.kill().await.unwrap();

        let model = fake_model(vec![
            shell(json!({"cmd": "true", "bg": true})),
            text_reply("ok", 1, 1),
        ])
        .await;
        let mut client = agent_in(&model, &id);
        client.open(false).await;
        client.prompt("go").await;
        assert!(tool_result(&model, 1).contains("Task 2"));
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn a_prompt_that_waits_for_a_changed_resume_does_not_move_a_command() {
        let (_docker, id, _gone) = workbench().await;
        let model = fake_model(vec![
            Reply::Sse(shell(json!({"cmd": "sleep 5", "bg": true}))),
            Reply::Sse(shell(json!({"cmd": "sleep 3; echo slept"}))),
            Reply::After(Duration::from_secs(4), text_reply("first", 1, 1)),
            Reply::Sse(text_reply("second", 1, 1)),
        ])
        .await;
        let mut client = agent_in(&model, &id);
        client.open(false).await;
        client.call("session/prompt", words(&client, "go")).await;
        requested(&model, 2).await;
        let resume = json!({
            "sessionId": client.session,
            "cwd": "/workspace",
            "mcpServers": [],
            "systemPrompt": {"mode": "append", "content": [{"type": "text", "text": "Changed."}]}
        });
        client.call("session/resume", resume).await;
        client
            .call("session/prompt", words(&client, "kumquat"))
            .await;
        let result = tool_result(&model, 2);
        assert!(result.contains("slept"), "{result}");
        assert!(!result.contains("still running"), "{result}");
        until_idle(&mut client).await;
        assert_eq!(client.said(), "firstsecond");
        let next = model.requests.lock().unwrap()[3].to_string();
        assert!(next.contains("Changed."), "{next}");
        assert!(next.contains("kumquat"), "{next}");
        assert!(next.contains("<background-task id="), "{next}");
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn a_command_that_leaves_processes_returns_when_it_exits_and_they_can_be_stopped() {
        let (docker, id, _gone) = workbench().await;
        let model = fake_model(vec![
            tool_reply(
                "shell",
                &arguments(json!({"cmd": "sleep 303 & (trap '' TERM; exec sleep 313) & echo launched", "timeout_sec": 60})),
                1,
                1,
            ),
            text_reply("ok", 1, 1),
            call("task_stop", json!({"task_id": "1"})),
            call("task_stop", json!({"task_id": "1", "force": true})),
            call("task_stop", json!({"task_id": "1"})),
            text_reply("stopped", 1, 1),
        ])
        .await;
        let mut client = agent_in(&model, &id);
        client.open(false).await;
        let started = std::time::Instant::now();
        client.prompt("go").await;
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "{:?}",
            started.elapsed()
        );
        let result = model.requests.lock().unwrap()[1].to_string();
        assert!(result.contains("launched"), "{result}");
        assert_eq!(count(&docker, &id, "sleep 303").await, 1);
        client.prompt("stop them").await;
        let asked = tool_result(&model, 3);
        assert!(
            asked.contains("exit code 0, but 1 of the processes"),
            "{asked}"
        );
        assert!(tool_result(&model, 4).contains("none of its processes run any more"));
        assert!(tool_result(&model, 5).contains("had already ended with exit code 0"));
        assert_eq!(count(&docker, &id, "sleep 3").await, 0);
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn a_cancel_kills_the_running_command_and_the_next_prompt_works() {
        let (docker, id, _gone) = workbench().await;
        let model = fake_model(vec![
            tool_reply(
                "shell",
                &arguments(json!({"cmd": "sleep 304 & sleep 305"})),
                1,
                1,
            ),
            text_reply("second", 1, 1),
        ])
        .await;
        let mut client = agent_in(&model, &id);
        client.open(false).await;
        let cancelled = client
            .prompt_and_cancel("first", Duration::from_secs(2))
            .await;
        assert_eq!(cancelled["stopReason"], "cancelled", "{cancelled}");
        for _ in 0..30 {
            if count(&docker, &id, "sleep 30").await == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert_eq!(count(&docker, &id, "sleep 30").await, 0);
        let answer = client.prompt("second prompt").await;
        assert_eq!(answer["stopReason"], "end_turn", "{answer}");
        let request = model.requests.lock().unwrap()[1].to_string();
        assert!(request.contains("the command was killed"), "{request}");
        assert!(request.contains("Cancelled by user"), "{request}");
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn a_write_that_the_shell_refuses_reports_why_even_with_a_large_content() {
        let (_docker, id, _gone) = workbench().await;
        let content = "x".repeat(6 * 1024 * 1024);
        let model = fake_model(vec![
            tool_reply(
                "write",
                &arguments(json!({"path": "/proc/nope/f.txt", "content": content})),
                1,
                1,
            ),
            text_reply("ok", 1, 1),
        ])
        .await;
        let mut client = agent_in(&model, &id);
        client.open(false).await;
        client.prompt("go").await;
        let result = model.requests.lock().unwrap()[1].to_string();
        assert!(result.contains("mkdir"), "{result}");
        assert!(!result.contains("Broken pipe"), "{result}");
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn long_output_keeps_its_tail_and_a_file_is_read_in_windows() {
        let (_docker, id, _gone) = workbench().await;
        let model = fake_model(vec![
            tool_reply(
                "shell",
                &arguments(json!({"cmd": "seq 1 200000; echo FAILED-AT-THE-END; exit 1"})),
                1,
                1,
            ),
            tool_reply(
                "write",
                &arguments(json!({"path": "w.txt", "content": "0123456789"})),
                1,
                1,
            ),
            tool_reply(
                "read",
                &arguments(json!({"path": "w.txt", "offset": 2, "length": 3})),
                1,
                1,
            ),
            text_reply("ok", 1, 1),
        ])
        .await;
        let mut client = agent_in(&model, &id);
        client.open(false).await;
        client.prompt("go").await;
        let requests = model.requests.lock().unwrap().clone();
        let shell = requests[1].to_string();
        assert!(shell.contains("FAILED-AT-THE-END"), "tail kept");
        assert!(
            shell.contains("chars elided"),
            "the context manager keeps head and tail"
        );
        assert!(shell.contains("exit code 1"));
        assert!(shell.len() < 300_000, "{}", shell.len());
        let read = requests[3].to_string();
        assert!(read.contains("234"), "{read}");
        assert!(read.contains("continue with offset 5"), "{read}");
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn its_tools_act_in_the_container_in_the_sessions_directory() {
        let (docker, id, _gone) = workbench().await;
        let model = fake_model(vec![
            tool_reply(
                "shell",
                "{\"cmd\":\"echo one > a.txt && pwd && exit 3\"}",
                1,
                1,
            ),
            tool_reply(
                "write",
                "{\"path\":\"sub/b.txt\",\"content\":\"two\\nlines\\n\"}",
                1,
                1,
            ),
            tool_reply("read", "{\"path\":\"sub/b.txt\"}", 1, 1),
            text_reply("done", 1, 1),
        ])
        .await;
        let mut client = agent_in(&model, &id);
        client.open(false).await;
        let answer = client.prompt("work").await;
        assert_eq!(answer["stopReason"], "end_turn", "{answer}");
        let requests = model.requests.lock().unwrap().clone();
        let shell_result = requests[1].to_string();
        assert!(shell_result.contains("/workspace"), "{shell_result}");
        assert!(shell_result.contains("exit code 3"), "{shell_result}");
        assert!(requests[3].to_string().contains("two\\nlines"));
        assert_eq!(sh(&docker, &id, "cat /workspace/a.txt").await, "one\n");
        assert_eq!(
            sh(&docker, &id, "cat /workspace/sub/b.txt").await,
            "two\nlines\n"
        );
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn a_missing_directory_fails_the_command_and_a_resume_moves_the_open_session() {
        let (_docker, id, _gone) = workbench().await;
        let model = fake_model(vec![
            shell(json!({"cmd": "pwd"})),
            call("read", json!({"path": "a.txt"})),
            call("write", json!({"path": "a.txt", "content": "a"})),
            text_reply("missing", 1, 1),
            shell(json!({"cmd": "pwd"})),
            shell(json!({"cmd": "cat", "bg": true})),
            text_reply("moved", 1, 1),
            call("write_stdin", json!({"task_id": "3", "data_file": "a.txt"})),
            text_reply("missing again", 1, 1),
        ])
        .await;
        let mut client = agent_in(&model, &id);
        client.call("initialize", initialize()).await;
        let new = json!({"cwd": "/nope", "mcpServers": []});
        let new = client.call("session/new", new).await;
        client.session = new["result"]["sessionId"].as_str().unwrap().into();
        client.prompt("go").await;
        let moved = json!({"sessionId": client.session, "cwd": "/srv", "mcpServers": []});
        client.call("session/resume", moved).await;
        client.prompt("again").await;
        let back = json!({"sessionId": client.session, "cwd": "/nope", "mcpServers": []});
        client.call("session/resume", back).await;
        client.prompt("and again").await;
        for request in [1, 2, 3, 8] {
            let result = tool_result(&model, request);
            assert!(result.contains("/nope"), "{request}: {result}");
            assert!(result.contains("no such file or directory"), "{result}");
        }
        let result = tool_result(&model, 5);
        assert!(result.contains("/srv"), "{result}");
    }
}

#[tokio::test]
async fn a_session_that_does_not_exist_cannot_be_resumed() {
    let model = fake_model(Vec::<String>::new()).await;
    let mut client = Client::start(settings(&model));
    for id in ["0123abcd", "../escape", ""] {
        let resumed = client.resume(id, false).await;
        assert!(resumed["error"].is_object(), "{id}: {resumed}");
    }
}

#[tokio::test]
async fn a_session_killed_in_the_middle_of_a_tool_call_resumes() {
    let dir = fresh_dir();
    let first = fake_model(vec![tool_reply("echo", "{\"text\":\"x\"}", 1, 1)]).await;
    let mut before = Client::start(settings_in(&first, &dir));
    before.open(true).await;
    let session = before.session.clone();
    let params = words(&before, "echo x");
    before.call("session/prompt", params).await;
    before.until_tool_call().await;
    before.child.kill().await.unwrap();

    let second = fake_model(vec![text_reply("Back again.", 1, 1)]).await;
    let mut after = Client::start(settings_in(&second, &dir));
    let resumed = after.resume(&session, true).await;
    assert!(resumed["result"].is_object(), "{resumed}");
    let answer = after.prompt("carry on").await;
    assert_eq!(answer["stopReason"], "end_turn", "{answer}");
    let request = second.requests.lock().unwrap()[0].to_string();
    assert!(request.contains("echo x"), "{request}");
    assert!(request.contains("carry on"), "{request}");
    assert!(
        !request.contains("tool_calls") || request.contains("\"role\":\"tool\""),
        "{request}"
    );
}

#[tokio::test]
async fn a_throttled_model_call_is_retried() {
    let model = fake_model(vec![
        Reply::Status(429, json!({"error": {"message": "slow down"}}).to_string()),
        Reply::Sse(text_reply("Fine.", 1, 1)),
    ])
    .await;
    let mut client = Client::start(settings(&model));
    client.open(false).await;
    let answer = client.prompt("go").await;
    assert_eq!(answer["stopReason"], "end_turn", "{answer}");
    assert_eq!(client.said(), "Fine.");
    assert_eq!(model.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn a_long_conversation_is_summarized_when_the_model_context_is_nearly_full() {
    let model = fake_model(vec![text_reply("A reply.", 1900, 1); 12]).await;
    let mut env = settings(&model);
    env.retain(|(name, _)| *name != "DUCKTORY_MODELS");
    env.push((
        "DUCKTORY_MODELS",
        r#"[{"id":"tiny","context_window":2000}]"#.into(),
    ));
    let mut client = Client::start(env);
    client.open(false).await;
    let long = "word ".repeat(400);
    for turn in 0..5 {
        let answer = client.prompt(&format!("{turn} {long}")).await;
        assert_eq!(answer["stopReason"], "end_turn", "{answer}");
    }
    let requests = model.requests.lock().unwrap().clone();
    assert!(
        requests
            .iter()
            .any(|r| r["messages"].to_string().to_lowercase().contains("summar")),
        "{} requests, none asked for a summary",
        requests.len()
    );
}

fn updates<'a>(client: &'a Client, kind: &str) -> Vec<&'a Value> {
    client
        .notifications
        .iter()
        .map(|n| &n["params"]["update"])
        .filter(|u| u["sessionUpdate"] == kind)
        .collect()
}

#[tokio::test]
async fn a_tool_call_is_reported_with_its_input_and_output() {
    let model = fake_model(vec![
        tool_reply("echo", "{\"text\":\"hi\"}", 1, 1),
        text_reply("All done.", 1, 1),
    ])
    .await;
    let mut client = Client::start(settings(&model));
    client.open(true).await;
    let answer = client.prompt("echo hi").await;
    assert_eq!(answer["stopReason"], "end_turn", "{answer}");
    let calls = updates(&client, "tool_call_update");
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0]["toolCallId"], "call_1");
    assert_eq!(calls[0]["title"], "echo");
    assert_eq!(calls[0]["status"], "in_progress");
    assert_eq!(calls[0]["rawInput"], json!({"text": "hi"}));
    assert_eq!(calls[1]["status"], "completed");
    assert!(calls[1].to_string().contains("echo: hi"));
    assert_eq!(client.said(), "All done.");
}

#[tokio::test]
async fn a_failed_tool_call_is_reported_as_failed() {
    let model = fake_model(vec![
        tool_reply("nope", "{}", 1, 1),
        text_reply("Sorry.", 1, 1),
    ])
    .await;
    let mut client = Client::start(settings(&model));
    client.open(false).await;
    client.prompt("go").await;
    let finished = updates(&client, "tool_call_update");
    assert_eq!(finished.len(), 2);
    assert_eq!(finished[1]["status"], "failed");
}

#[tokio::test]
async fn the_todo_tool_is_offered_and_its_list_is_reported_as_a_plan() {
    let todos = json!({"todos": [
        {"content": "Write it", "activeForm": "Writing it", "status": "in_progress"},
        {"content": "Test it", "activeForm": "Testing it", "status": "pending"}
    ]});
    let model = fake_model(vec![
        tool_reply("todo_write", &todos.to_string(), 1, 1),
        text_reply("Planned.", 1, 1),
    ])
    .await;
    let mut client = Client::start(settings(&model));
    client.open(false).await;
    let answer = client.prompt("plan").await;
    assert_eq!(answer["stopReason"], "end_turn", "{answer}");
    let request = model.requests.lock().unwrap()[0].to_string();
    assert!(request.contains("\"name\":\"todo_write\""));
    let plans = updates(&client, "plan_update");
    assert_eq!(plans.len(), 1);
    let entries = plans[0]["plan"]["entries"].as_array().unwrap();
    assert_eq!(entries[0]["content"], "Write it");
    assert_eq!(entries[0]["status"], "in_progress");
    assert_eq!(entries[1]["status"], "pending");
    assert!(
        updates(&client, "tool_call_update")[1]
            .to_string()
            .contains("todos remaining")
    );
}

#[tokio::test]
async fn a_cancel_during_an_mcp_call_ends_the_turn_promptly() {
    let model = fake_model(vec![tool_reply("echo", "{\"text\":\"x\"}", 1, 1)]).await;
    let mut client = Client::start(settings(&model));
    client.open(true).await;
    let params = words(&client, "echo x");
    client.call("session/prompt", params).await;
    client.until_tool_call().await;
    let started = std::time::Instant::now();
    client.cancel().await;
    let cancelled = until_idle(&mut client).await;
    assert_eq!(cancelled["stopReason"], "cancelled", "{cancelled}");
    assert!(started.elapsed() < Duration::from_secs(10));
}

#[tokio::test]
async fn a_client_that_asks_for_version_1_is_refused() {
    let model = fake_model(Vec::<String>::new()).await;
    let mut client = Client::start(settings(&model));
    let refused = client
        .call(
            "initialize",
            json!({"protocolVersion": 1, "clientCapabilities": {}}),
        )
        .await;
    assert_eq!(refused["error"]["code"], -32022, "{refused}");
    assert_eq!(
        refused["error"]["data"],
        json!({"requested": 1, "supported": [2]}),
        "{refused}"
    );
}

#[tokio::test]
async fn a_prompt_is_answered_when_inserted_and_the_turn_is_reported() {
    let model = fake_model(vec![
        tool_reply("echo", "{\"text\":\"ping\"}", 1_000_000, 0),
        text_reply("done", 1_000_000, 500_000),
    ])
    .await;
    let mut client = Client::start(settings(&model));
    let init = client.call("initialize", initialize()).await;
    assert_eq!(init["result"]["protocolVersion"], 2);
    assert_eq!(init["result"]["info"]["name"], "ducktory-agent");
    let capabilities = &init["result"]["capabilities"]["session"];
    assert!(capabilities["systemPrompt"].is_object(), "{init}");
    assert!(capabilities["mcp"]["acp"].is_object(), "{init}");
    let new = client.open(true).await;
    let option = &new["result"]["configOptions"][0];
    assert_eq!(option["configId"], "model", "{new}");
    assert_eq!(option["currentValue"], "small");

    let answer = client
        .call("session/prompt", words(&client, "use the tool"))
        .await;
    let message = answer["result"]["messageId"].clone();
    assert!(message.is_string(), "{answer}");
    let idle = until_idle(&mut client).await;
    assert_eq!(idle["stopReason"], "end_turn", "{idle}");
    assert!(idle.get("usage").is_none(), "{idle}");
    assert_eq!(
        kinds(&client),
        [
            "user_message",
            "running",
            "usage_update",
            "tool_call_update in_progress",
            "tool_call_update completed",
            "agent_message_chunk",
            "usage_update",
            "idle",
        ]
    );
    assert_eq!(updates(&client, "user_message")[0]["messageId"], message);
    assert!(updates(&client, "agent_message_chunk")[0]["messageId"].is_string());
    assert_eq!(client.said(), "done");
    assert_eq!(client.costs(), vec![1.0, 3.0]);
    assert_eq!(client.used(), vec![1_000_000, 1_000_000]);
    let methods: Vec<&str> = client
        .mcp_calls
        .iter()
        .map(|c| c["method"].as_str().unwrap())
        .collect();
    assert_eq!(methods, ["tools/list", "tools/call"]);
    let requests = model.requests.lock().unwrap().clone();
    assert!(requests[0].to_string().contains("You are on Station S."));
    assert!(requests[1].to_string().contains("echo: ping"));
}

#[tokio::test]
async fn the_model_is_chosen_before_the_first_prompt() {
    let model = fake_model(vec![text_reply("Hi", 1_000_000, 0)]).await;
    let mut client = Client::start(settings(&model));
    client.open(false).await;
    let unknown = client
        .call("session/set_config_option", model_is(&client, "nope"))
        .await;
    assert_eq!(unknown["error"]["code"], -32602, "{unknown}");
    let set = client
        .call("session/set_config_option", model_is(&client, "big"))
        .await;
    assert_eq!(set["result"]["configOptions"][0]["currentValue"], "big");
    client.call("session/prompt", words(&client, "hi")).await;
    until_idle(&mut client).await;
    assert_eq!(model.requests.lock().unwrap()[0]["model"], "big");
    assert_eq!(client.costs(), vec![10.0]);
    let same = client
        .call("session/set_config_option", model_is(&client, "big"))
        .await;
    assert!(same["result"].is_object(), "{same}");
    let late = client
        .call("session/set_config_option", model_is(&client, "small"))
        .await;
    assert_eq!(late["error"]["code"], -32602, "{late}");
}

#[tokio::test]
async fn a_prompt_during_a_tool_call_is_inserted_before_the_next_model_request() {
    let model = fake_model(vec![
        tool_reply("echo", "{\"text\":\"ping\"}", 1, 1),
        text_reply("done", 1, 1),
    ])
    .await;
    let dir = fresh_dir();
    let mut client = Client::start(settings_in(&model, &dir));
    client.open(true).await;
    client.call("session/prompt", words(&client, "first")).await;
    let call = loop {
        let line = client.lines.next_line().await.unwrap().unwrap();
        let message: Value = serde_json::from_str(&line).unwrap();
        if message["method"] != "mcp/message" {
            client.notifications.push(message);
            continue;
        }
        if message["params"]["method"] == "tools/call" {
            break message;
        }
        let reply = client.mcp(&message["params"]);
        client
            .send(json!({"jsonrpc": "2.0", "id": message["id"], "result": reply}))
            .await;
    };
    let params = words(&client, "kumquat");
    let steered = ask(&mut client, "session/prompt", params).await;
    let quiet = Duration::from_millis(500);
    while let Ok(line) = tokio::time::timeout(quiet, client.lines.next_line()).await {
        let message: Value = serde_json::from_str(&line.unwrap().unwrap()).unwrap();
        assert_ne!(message["id"], steered, "{message}");
    }
    client.notifications.clear();
    let reply = client.mcp(&call["params"]);
    client
        .send(json!({"jsonrpc": "2.0", "id": call["id"], "result": reply}))
        .await;
    let heard = until_answer(&mut client, steered).await;
    let message = heard.last().unwrap()["result"]["messageId"].clone();
    assert!(message.is_string());
    assert_eq!(kinds(&client), ["tool_call_update completed"]);
    let idle = until_idle(&mut client).await;
    assert_eq!(idle["stopReason"], "end_turn", "{idle}");
    assert_eq!(
        kinds(&client),
        [
            "tool_call_update completed",
            "user_message",
            "agent_message_chunk",
            "usage_update",
            "idle",
        ]
    );
    assert_eq!(updates(&client, "user_message")[0]["messageId"], message);
    let requests = model.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 2);
    assert!(!requests[0].to_string().contains("kumquat"));
    let sent = requests[1]["messages"].as_array().unwrap();
    assert_eq!(sent[sent.len() - 2]["role"], "tool", "{}", requests[1]);
    assert!(sent[sent.len() - 1].to_string().contains("kumquat"));
    let saved = client.session.clone();
    client.child.kill().await.unwrap();

    let second = fake_model(Vec::<String>::new()).await;
    let mut after = Client::start(settings_in(&second, &dir));
    after.replay(&saved).await;
    assert_eq!(
        kinds(&after),
        [
            "user_message",
            "tool_call_update in_progress",
            "tool_call_update completed",
            "user_message",
            "agent_message",
            "replay_complete",
            "idle",
        ]
    );
}

#[tokio::test]
async fn new_mcp_servers_from_a_resume_apply_before_a_waiting_prompt() {
    let model = fake_model(vec![
        tool_reply("echo", "{\"text\":\"ping\"}", 1, 1),
        text_reply("done", 1, 1),
        text_reply("again", 1, 1),
    ])
    .await;
    let mut client = Client::start(settings(&model));
    client.open(true).await;
    client.call("session/prompt", words(&client, "first")).await;
    let call = loop {
        let line = client.lines.next_line().await.unwrap().unwrap();
        let message: Value = serde_json::from_str(&line).unwrap();
        if message["method"] != "mcp/message" {
            continue;
        }
        if message["params"]["method"] == "tools/call" {
            break message;
        }
        let reply = client.mcp(&message["params"]);
        client
            .send(json!({"jsonrpc": "2.0", "id": message["id"], "result": reply}))
            .await;
    };
    let resumed = client
        .call(
            "session/resume",
            json!({"sessionId": client.session, "cwd": "/workspace", "mcpServers": [{"type": "acp", "name": "matara", "serverId": "srv-2"}]}),
        )
        .await;
    assert!(resumed["result"].is_object(), "{resumed}");
    let params = words(&client, "kumquat");
    let second = ask(&mut client, "session/prompt", params).await;
    let reply = client.mcp(&call["params"]);
    client
        .send(json!({"jsonrpc": "2.0", "id": call["id"], "result": reply}))
        .await;
    let heard = until_answer(&mut client, second).await;
    assert_eq!(
        heard[heard.len() - 2]["params"]["update"]["stopReason"],
        "end_turn"
    );
    until_idle(&mut client).await;
    assert_eq!(client.mcp_calls.last().unwrap()["serverId"], "srv-2");
    let requests = model.requests.lock().unwrap().clone();
    assert!(!requests[1].to_string().contains("kumquat"));
    assert!(requests[2].to_string().contains("kumquat"));
}

#[tokio::test]
async fn a_prompt_during_the_final_answer_continues_the_same_work() {
    let model = fake_model(vec![
        Reply::After(Duration::from_millis(600), text_reply("one", 1, 1)),
        Reply::Sse(text_reply("two", 1, 1)),
    ])
    .await;
    let mut client = Client::start(settings(&model));
    client.open(false).await;
    client.call("session/prompt", words(&client, "first")).await;
    requested(&model, 1).await;
    let params = words(&client, "kumquat");
    let second = ask(&mut client, "session/prompt", params).await;
    let heard = until_answer(&mut client, second).await;
    assert!(heard.last().unwrap()["result"]["messageId"].is_string());
    let idle = until_idle(&mut client).await;
    assert_eq!(idle["stopReason"], "end_turn", "{idle}");
    let states: Vec<String> = kinds(&client)
        .into_iter()
        .filter(|kind| ["running", "user_message", "idle"].contains(&kind.as_str()))
        .collect();
    assert_eq!(states, ["user_message", "running", "user_message", "idle"]);
    assert_eq!(client.said(), "onetwo");
    let requests = model.requests.lock().unwrap().clone();
    assert!(!requests[0].to_string().contains("kumquat"));
    assert!(requests[1].to_string().contains("kumquat"));
}

#[tokio::test]
async fn a_cancel_ends_the_work_as_cancelled_and_refuses_waiting_prompts() {
    let model = fake_model(vec![
        Reply::After(Duration::from_secs(30), text_reply("too late", 1, 1)),
        Reply::Sse(text_reply("after", 1, 1)),
    ])
    .await;
    let mut client = Client::start(settings(&model));
    client.open(false).await;
    client.call("session/prompt", words(&client, "first")).await;
    requested(&model, 1).await;
    let params = words(&client, "persimmon");
    let held = ask(&mut client, "session/prompt", params).await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    client
        .send(json!({"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": client.session}}))
        .await;
    let heard = until_answer(&mut client, held).await;
    assert_eq!(heard.last().unwrap()["error"]["code"], -32800);
    let idle = until_idle(&mut client).await;
    assert_eq!(idle["stopReason"], "cancelled", "{idle}");
    client.call("session/prompt", words(&client, "next")).await;
    let idle = until_idle(&mut client).await;
    assert_eq!(idle["stopReason"], "end_turn", "{idle}");
    assert_eq!(client.said(), "after");
    assert!(
        !model.requests.lock().unwrap()[1]
            .to_string()
            .contains("persimmon")
    );
}

#[tokio::test]
async fn a_repeated_idempotency_key_does_not_insert_a_prompt_twice() {
    let dir = fresh_dir();
    let model = fake_model(vec![Reply::After(
        Duration::from_millis(500),
        text_reply("once", 1, 1),
    )])
    .await;
    let mut client = Client::start(settings_in(&model, &dir));
    client.open(false).await;
    let mut params = words(&client, "go");
    params["idempotencyKey"] = json!("key-1");
    let first = client.call("session/prompt", params.clone()).await;
    let during = client.call("session/prompt", params.clone()).await;
    assert_eq!(
        during["result"]["messageId"], first["result"]["messageId"],
        "{during}"
    );
    until_idle(&mut client).await;
    let session = client.session.clone();
    client.child.kill().await.unwrap();

    let mut client = Client::start(settings_in(&model, &dir));
    client.resume(&session, false).await;
    let later = client.call("session/prompt", params).await;
    assert_eq!(
        later["result"]["messageId"], first["result"]["messageId"],
        "{later}"
    );
    assert_eq!(model.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_new_process_resumes_the_session_and_replays_it_when_asked() {
    let dir = fresh_dir();
    let first = fake_model(vec![
        tool_reply("echo", "{\"text\":\"x\"}", 1_000_000, 0),
        text_reply("Blue.", 1_000_000, 0),
    ])
    .await;
    let mut before = Client::start(settings_in(&first, &dir));
    before.open(true).await;
    let answer = before
        .call("session/prompt", words(&before, "What color?"))
        .await;
    until_idle(&mut before).await;
    let id = before.session.clone();
    before.child.kill().await.unwrap();

    let second = fake_model(vec![text_reply("Still blue.", 1_000_000, 0)]).await;
    let mut quiet = Client::start(settings_in(&second, &dir));
    let resumed = quiet.resume(&id, false).await;
    assert_eq!(resumed["result"]["configOptions"][0]["configId"], "model");
    assert_eq!(kinds(&quiet), ["idle"]);
    assert!(
        updates(&quiet, "state_update")[0]
            .get("stopReason")
            .is_none()
    );
    quiet.child.kill().await.unwrap();

    let mut after = Client::start(settings_in(&second, &dir));
    let resumed = after.replay(&id).await;
    assert!(resumed["result"].is_object(), "{resumed}");
    assert_eq!(
        kinds(&after),
        [
            "user_message",
            "tool_call_update in_progress",
            "tool_call_update completed",
            "agent_message",
            "replay_complete",
            "idle",
        ]
    );
    assert_eq!(
        updates(&after, "user_message")[0]["messageId"],
        answer["result"]["messageId"]
    );
    assert_eq!(
        updates(&after, "agent_message")[0]["content"][0]["text"],
        "Blue."
    );
    after
        .call("session/prompt", words(&after, "And now?"))
        .await;
    until_idle(&mut after).await;
    let request = second.requests.lock().unwrap()[0].to_string();
    assert!(request.contains("What color?"), "{request}");
    assert!(request.contains("You are on Station S."), "{request}");
    assert_eq!(after.costs(), vec![3.0]);
}

#[tokio::test]
async fn sessions_are_listed_with_the_directory_they_were_last_opened_in() {
    async fn listed(client: &mut Client, params: Value) -> Vec<Value> {
        let answer = client.call("session/list", params).await;
        let sessions = answer["result"]["sessions"].as_array().unwrap();
        sessions.iter().map(|s| s["cwd"].clone()).collect()
    }
    let dir = fresh_dir();
    let model = fake_model(vec![text_reply("ok", 1, 1)]).await;
    let mut before = Client::start(settings_in(&model, &dir));
    before.open(false).await;
    before.prompt("go").await;
    let id = before.session.clone();
    assert_eq!(listed(&mut before, json!({})).await, ["/workspace"]);
    let moved = json!({"sessionId": id, "cwd": "/srv/a", "mcpServers": []});
    let answer = before.call("session/resume", moved).await;
    assert!(answer["result"].is_object(), "{answer}");
    assert_eq!(listed(&mut before, json!({})).await, ["/srv/a"]);
    before.child.kill().await.unwrap();

    let mut after = Client::start(settings_in(&model, &dir));
    after.call("initialize", initialize()).await;
    assert_eq!(
        listed(&mut after, json!({"cwd": "/srv/a"})).await,
        ["/srv/a"]
    );
    assert!(
        listed(&mut after, json!({"cwd": "/workspace"}))
            .await
            .is_empty()
    );
    std::fs::remove_file(dir.join("history").join(format!("{id}.cwd"))).unwrap();
    assert!(listed(&mut after, json!({})).await.is_empty());
    let answer = after
        .reopen(json!({"sessionId": id, "cwd": "/srv/b", "mcpServers": []}))
        .await;
    assert!(answer["result"].is_object(), "{answer}");
    assert_eq!(listed(&mut after, json!({})).await, ["/srv/b"]);
}

#[tokio::test]
async fn sessions_are_listed_and_closing_one_cancels_its_work() {
    let model = fake_model(vec![Reply::After(
        Duration::from_secs(30),
        text_reply("too late", 1, 1),
    )])
    .await;
    let mut client = Client::start(settings(&model));
    client.open(false).await;
    let id = client.session.clone();
    let listed = client.call("session/list", json!({})).await;
    assert_eq!(listed["result"]["sessions"][0]["sessionId"], id, "{listed}");
    assert_eq!(listed["result"]["sessions"][0]["cwd"], "/workspace");
    client.call("session/prompt", words(&client, "go")).await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    let close = ask(&mut client, "session/close", json!({"sessionId": id})).await;
    let heard = until_answer(&mut client, close).await;
    assert!(heard.last().unwrap()["result"].is_object());
    assert_eq!(
        heard[heard.len() - 2]["params"]["update"]["stopReason"],
        "cancelled"
    );
    let gone = client.call("session/prompt", words(&client, "go")).await;
    assert_eq!(gone["error"]["code"], -32002, "{gone}");
    assert_eq!(gone["error"]["data"]["sessionId"], id, "{gone}");
    let back = client
        .call(
            "session/resume",
            json!({"sessionId": id, "cwd": "/workspace", "mcpServers": []}),
        )
        .await;
    assert!(back["result"].is_object(), "{back}");
    let missing = client
        .call(
            "session/resume",
            json!({"sessionId": "0123abcd", "cwd": "/workspace", "mcpServers": []}),
        )
        .await;
    assert_eq!(missing["error"]["code"], -32002, "{missing}");
    let relative = client
        .call("session/list", json!({"cwd": "workspace"}))
        .await;
    assert_eq!(relative["error"]["code"], -32602, "{relative}");
}

#[tokio::test]
async fn idle_says_why_the_work_stopped() {
    let tool = tool_reply("echo", "{\"text\":\"x\"}", 1, 1);
    let model = fake_model(vec![
        Reply::Status(
            400,
            json!({"error": {"message": "upstream says no"}}).to_string(),
        ),
        Reply::Sse(tool.clone()),
        Reply::Sse(tool),
    ])
    .await;
    let mut env = settings(&model);
    env.retain(|(name, _)| *name != "DUCKTORY_MAX_MODEL_CALLS");
    env.push(("DUCKTORY_MAX_MODEL_CALLS", "2".into()));
    let mut client = Client::start(env);
    client.open(true).await;
    client.call("session/prompt", words(&client, "one")).await;
    let failed = until_idle(&mut client).await;
    assert_eq!(failed["stopReason"], "error", "{failed}");
    assert!(
        failed["error"]["message"]
            .as_str()
            .unwrap()
            .contains("model call failed"),
        "{failed}"
    );
    client.call("session/prompt", words(&client, "two")).await;
    let limited = until_idle(&mut client).await;
    assert_eq!(limited["stopReason"], "max_turn_requests", "{limited}");
}

#[tokio::test]
async fn a_prompt_that_cannot_be_inserted_is_answered_with_the_reason() {
    let model = fake_model(vec![text_reply("fine", 1, 1)]).await;
    let mut client = Client::start(settings(&model));
    client.mcp.fail_lists = 1;
    client.open(true).await;
    let first = client.call("session/prompt", words(&client, "one")).await;
    let message = first["error"]["message"].as_str().unwrap();
    assert!(message.contains("list is broken today"), "{first}");
    let image = client
        .call(
            "session/prompt",
            json!({"sessionId": client.session, "prompt": [{"type": "image", "data": "", "mimeType": "image/png"}]}),
        )
        .await;
    assert_eq!(image["error"]["code"], -32602, "{image}");
    client
        .call(
            "session/prompt",
            json!({"sessionId": client.session, "prompt": [{"type": "text", "text": "read "}, {"type": "resource_link", "name": "notes", "uri": "file:///workspace/notes.md"}]}),
        )
        .await;
    until_idle(&mut client).await;
    assert_eq!(client.said(), "fine");
    let request = model.requests.lock().unwrap()[0].to_string();
    assert!(
        request.contains("read [notes](file:///workspace/notes.md)"),
        "{request}"
    );
}
