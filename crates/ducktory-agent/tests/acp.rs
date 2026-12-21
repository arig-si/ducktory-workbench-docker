use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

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

async fn fake_model(replies: Vec<String>) -> Model {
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
            let head = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                reply.len()
            );
            socket.write_all(head.as_bytes()).await.unwrap();
            socket.write_all(reply.as_bytes()).await.unwrap();
            socket.shutdown().await.ok();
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
}

const MODELS: &str = r#"[{"id":"small","input":1.0,"output":2.0},{"id":"big","input":10.0,"output":20.0,"cached_read":1.0},{"id":"free"}]"#;

fn settings(model: &Model) -> Vec<(&'static str, String)> {
    vec![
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
            .stderr(Stdio::null())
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
                let result = self.mcp(&message["params"]);
                self.mcp_calls.push(message["params"].clone());
                self.send(
                    json!({"jsonrpc": "2.0", "id": message["id"], "result": {"result": result}}),
                )
                .await;
            } else if message.get("method").is_some() {
                self.notifications.push(message);
            } else if message["id"] == json!(id) {
                return message;
            }
        }
    }

    fn mcp(&self, params: &Value) -> Value {
        match params["method"].as_str().unwrap() {
            "tools/list" => json!({"tools": [{
                "name": "echo",
                "description": "Echo the text",
                "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]}
            }]}),
            "tools/call" => {
                json!({"content": [{"type": "text", "text": format!("echo: {}", params["params"]["arguments"]["text"].as_str().unwrap())}]})
            }
            other => panic!("unexpected MCP method {other}"),
        }
    }

    async fn open(&mut self, mcp: bool) -> Value {
        let init = self
            .call(
                "initialize",
                json!({"protocolVersion": 1, "clientCapabilities": {}}),
            )
            .await;
        assert_eq!(
            init["result"]["agentCapabilities"]["mcpCapabilities"]["acp"],
            true
        );
        let servers = if mcp {
            json!([{"type": "acp", "name": "matara", "serverId": "srv-1"}])
        } else {
            json!([])
        };
        self.call(
            "session/new",
            json!({
                "cwd": "/workspace",
                "mcpServers": servers,
                "systemPrompt": {"mode": "append", "content": [{"type": "text", "text": "You are on Station S."}]}
            }),
        )
        .await
    }

    async fn prompt(&mut self, text: &str) -> Value {
        self.call(
            "session/prompt",
            json!({"sessionId": "1", "prompt": [{"type": "text", "text": text}]}),
        )
        .await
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

#[tokio::test]
async fn it_answers_a_prompt_and_reports_cost_as_it_goes() {
    let model = fake_model(vec![text_reply("Hello", 1_000_000, 500_000)]).await;
    let mut client = Client::start(settings(&model));
    let new = client.open(false).await;
    assert_eq!(new["result"]["sessionId"], "1");
    let option = &new["result"]["configOptions"][0];
    assert_eq!(option["id"], "model");
    assert_eq!(option["category"], "model");
    assert_eq!(option["currentValue"], "small");
    assert_eq!(option["options"].as_array().unwrap().len(), 3);

    let answer = client.prompt("hi").await;
    assert_eq!(answer["result"]["stopReason"], "end_turn");
    assert_eq!(client.said(), "Hello");
    assert_eq!(client.costs(), vec![2.0]);
    let request = model.requests.lock().unwrap()[0].clone();
    assert_eq!(request["model"], "small");
    assert!(request.to_string().contains("You are on Station S."));
}

#[tokio::test]
async fn the_model_is_chosen_with_set_config_option_before_the_first_prompt() {
    let model = fake_model(vec![text_reply("Hi", 1_000_000, 0)]).await;
    let mut client = Client::start(settings(&model));
    client.open(false).await;
    let unknown = client
        .call(
            "session/set_config_option",
            json!({"sessionId": "1", "configId": "model", "type": "select", "value": "nope"}),
        )
        .await;
    assert!(unknown["error"].is_object());
    let set = client
        .call(
            "session/set_config_option",
            json!({"sessionId": "1", "configId": "model", "type": "select", "value": "big"}),
        )
        .await;
    assert_eq!(set["result"]["configOptions"][0]["currentValue"], "big");
    client.prompt("hi").await;
    assert_eq!(model.requests.lock().unwrap()[0]["model"], "big");
    assert_eq!(client.costs(), vec![10.0]);
    let late = client
        .call(
            "session/set_config_option",
            json!({"sessionId": "1", "configId": "model", "type": "select", "value": "small"}),
        )
        .await;
    assert!(late["error"].is_object());
}

#[tokio::test]
async fn a_model_without_prices_reports_no_cost() {
    let model = fake_model(vec![text_reply("Hi", 10, 10)]).await;
    let mut client = Client::start(settings(&model));
    client.open(false).await;
    client
        .call(
            "session/set_config_option",
            json!({"sessionId": "1", "configId": "model", "type": "select", "value": "free"}),
        )
        .await;
    let answer = client.prompt("hi").await;
    assert_eq!(answer["result"]["stopReason"], "end_turn");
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
    client.prompt("more").await;
    assert_eq!(client.costs(), vec![1.0, 3.0, 4.0]);
    assert_eq!(client.mcp_calls.len(), 2);
    let _ = client.child.start_kill();
}

#[tokio::test]
async fn only_acp_mcp_servers_and_the_workspace_are_accepted() {
    let model = fake_model(vec![]).await;
    let mut client = Client::start(settings(&model));
    client
        .call(
            "initialize",
            json!({"protocolVersion": 1, "clientCapabilities": {}}),
        )
        .await;
    let http = client
        .call(
            "session/new",
            json!({"cwd": "/workspace", "mcpServers": [{"type": "http", "name": "x", "url": "http://x", "headers": []}]}),
        )
        .await;
    assert!(http["error"].is_object());
    let elsewhere = client
        .call("session/new", json!({"cwd": "/tmp", "mcpServers": []}))
        .await;
    assert!(elsewhere["error"].is_object());
}

#[tokio::test]
async fn it_stops_after_the_configured_number_of_model_calls() {
    let tool = tool_reply("echo", "{\"text\":\"x\"}", 1, 1);
    let model = fake_model(vec![tool.clone(), tool.clone(), tool.clone()]).await;
    let mut env = settings(&model);
    env.retain(|(name, _)| *name != "DUCKTORY_MAX_MODEL_CALLS");
    env.push(("DUCKTORY_MAX_MODEL_CALLS", "2".into()));
    let mut client = Client::start(env);
    client.open(true).await;
    let answer = client.prompt("loop").await;
    assert!(answer["error"].is_object(), "{answer}");
    assert_eq!(model.requests.lock().unwrap().len(), 2);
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

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn its_tools_act_in_the_container_in_workspace() {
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
        let _gone = Gone(docker.clone(), id.clone());
        docker.start_container(&id, None).await.unwrap();
        sh(&docker, &id, "mkdir -p /workspace").await;

        let model = fake_model(vec![
            tool_reply(
                "shell",
                "{\"command\":\"echo one > a.txt && pwd && exit 3\"}",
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
        let mut env = settings(&model);
        env.retain(|(name, _)| *name != "DUCKTORY_CONTAINER");
        env.push(("DUCKTORY_CONTAINER", id.clone()));
        for name in ["DOCKER_HOST", "DOCKER_CERT_PATH", "DOCKER_TLS_VERIFY"] {
            if let Ok(value) = std::env::var(name) {
                env.push((Box::leak(name.to_string().into_boxed_str()), value));
            }
        }
        let mut client = Client::start(env);
        client.open(false).await;
        let answer = client.prompt("work").await;
        assert_eq!(answer["result"]["stopReason"], "end_turn", "{answer}");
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
}
