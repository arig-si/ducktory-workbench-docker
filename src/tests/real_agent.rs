use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::StreamExt;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::server::{Conn, Server};
use super::{changed, create_params, tempfile_dir, timing};
use crate::config::Config;
use crate::docker::{Docker, Engine, ExecSpec};
use crate::provider::Provider;
use crate::socket;

fn chunk(value: Value) -> String {
    format!("data: {value}\n\n")
}

fn usage(input: u64) -> String {
    chunk(
        json!({"choices": [], "usage": {"prompt_tokens": input, "completion_tokens": 1, "total_tokens": input + 1}}),
    )
}

fn text_reply(text: &str) -> String {
    [
        chunk(json!({"choices": [{"delta": {"role": "assistant", "content": text}, "index": 0}]})),
        chunk(json!({"choices": [{"finish_reason": "stop", "delta": {}, "index": 0}]})),
        usage(1),
        "data: [DONE]\n\n".into(),
    ]
    .concat()
}

fn tool_reply(arguments: Value) -> String {
    [
        chunk(json!({"choices": [{"delta": {"role": "assistant", "tool_calls": [{"index": 0, "id": "call_1", "type": "function", "function": {"name": "shell", "arguments": arguments.to_string()}}]}, "index": 0}]})),
        chunk(json!({"choices": [{"finish_reason": "tool_calls", "delta": {}, "index": 0}]})),
        usage(1),
        "data: [DONE]\n\n".into(),
    ]
    .concat()
}

async fn fake_model(replies: Vec<String>) -> (String, Arc<Mutex<Vec<Value>>>) {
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
            tokio::spawn(async move {
                let head = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    reply.len()
                );
                let _ = socket.write_all(head.as_bytes()).await;
                let _ = socket.write_all(reply.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });
    (url, requests)
}

fn built_agent() -> std::path::PathBuf {
    let output = std::process::Command::new(env!("CARGO"))
        .args(["build", "-p", "ducktory-agent", "--message-format=json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find_map(|message| message["executable"].as_str().map(std::path::PathBuf::from))
        .expect("cargo reports the executable")
}

struct Acp {
    conn: Conn,
    sent: u64,
    received: u64,
    next: u64,
    session: String,
}

impl Acp {
    async fn send(&mut self, value: Value) {
        self.sent += 1;
        self.conn
            .notify(
                "agent/message",
                json!({"workbenchId": "wb_1", "seq": self.sent, "message": value.to_string()}),
            )
            .await;
    }

    async fn call(&mut self, method: &str, params: Value) -> Value {
        self.next += 1;
        let id = self.next;
        self.send(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
            .await;
        self.answer(id).await
    }

    async fn next_message(&mut self) -> Value {
        let frame =
            tokio::time::timeout(Duration::from_secs(60), self.conn.recv_json_without_acks())
                .await
                .expect("the agent answers through the provider");
        assert_eq!(frame["method"], "client/message", "{frame}");
        self.received = frame["params"]["seq"].as_u64().unwrap();
        serde_json::from_str(frame["params"]["message"].as_str().unwrap()).unwrap()
    }

    async fn answer(&mut self, id: u64) -> Value {
        loop {
            let message = self.next_message().await;
            if message["id"] == json!(id) {
                return message;
            }
        }
    }

    async fn insert(&mut self, text: &str) {
        let answer = self
            .call(
                "session/prompt",
                json!({"sessionId": self.session, "prompt": [{"type": "text", "text": text}]}),
            )
            .await;
        assert!(answer["result"]["messageId"].is_string(), "{answer}");
    }

    async fn until_idle(&mut self) -> Value {
        loop {
            let message = self.next_message().await;
            if message["params"]["update"]["state"] == "idle" {
                return message["params"]["update"].clone();
            }
        }
    }

    async fn prompt(&mut self, text: &str) -> Value {
        self.insert(text).await;
        self.until_idle().await
    }
}

async fn container_output(engine: &Engine, container: &str, command: &str) -> String {
    let process = engine
        .exec(&ExecSpec {
            container_id: container.to_string(),
            command: ["sh", "-c", command].map(String::from).to_vec(),
            env: vec![],
        })
        .await
        .unwrap();
    let mut out = Vec::new();
    let mut stdout = process.stdout;
    while let Some(chunk) = stdout.next().await {
        out.extend(chunk.unwrap());
    }
    String::from_utf8_lossy(&out).into_owned()
}

struct Cleanup(Arc<Engine>, String);

impl Drop for Cleanup {
    fn drop(&mut self) {
        let (engine, id) = (self.0.clone(), self.1.clone());
        let _ = std::thread::spawn(move || {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                for f in engine.list(&id).await.unwrap_or_default() {
                    let _ = engine.remove(&f.container_id).await;
                }
            })
        })
        .join();
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn the_real_agent_started_by_the_provider_survives_a_timeout_a_cancel_and_works_after() {
    let agent = built_agent();
    let provider_id = format!("wprv_agent{}", std::process::id());
    let engine = Arc::new(Engine::connect().unwrap());
    let _cleanup = Cleanup(engine.clone(), provider_id.clone());
    let (url, requests) = fake_model(vec![
        tool_reply(json!({"cmd": "echo started; sleep 311", "timeout_sec": 1})),
        text_reply("first done"),
        tool_reply(json!({"cmd": "sleep 312"})),
        text_reply("third done"),
    ])
    .await;

    let dir = tempfile_dir::Dir::new("real-agent");
    let token_file = dir.0.join("token");
    std::fs::write(&token_file, "t\n").unwrap();
    let env_file = dir.0.join("ducktory.env");
    std::fs::write(&env_file, "DUCKTORY_API_KEY=sk-real-agent\n").unwrap();
    let server = Server::start().await;
    let config = Config::parse(&format!(
        "matara_url: {}\ntoken_file: {}\noffers:\n  - {{name: general, capacity: 1, image: \"alpine:3\"}}\nharnesses:\n  ducktory:\n    env_file: {}\n    base_url: {url}\n    api: chat\n    models: [m]\n    data_dir: {}\n",
        server.url,
        token_file.display(),
        env_file.display(),
        dir.0.join("sessions").display()
    ))
    .unwrap();
    let provider = Provider::new(&config, engine.clone(), agent, super::http_client(None));
    let task = tokio::spawn(socket::run(
        provider,
        socket::Settings {
            url: config.matara_url,
            token_file: config.token_file,
            timing: timing(),
            tls: None,
        },
    ));
    let mut conn = server.accept().await;
    conn.initialize_as(&provider_id).await;
    conn.call("workbench/create", create_params("wb_1", "general"))
        .await;
    assert_eq!(changed(&mut conn).await["state"], "ready");
    let container = engine.list(&provider_id).await.unwrap()[0]
        .container_id
        .clone();
    container_output(&engine, &container, "mkdir -p /workspace").await;

    let answer = conn
        .call(
            "agent/start",
            json!({"workbenchId": "wb_1", "harness": "ducktory"}),
        )
        .await;
    assert_eq!(answer["result"], json!({}), "{answer}");
    conn.call(
        "agent/attach",
        json!({"workbenchId": "wb_1", "lastReceived": 0}),
    )
    .await;
    let mut acp = Acp {
        conn,
        sent: 0,
        received: 0,
        next: 0,
        session: String::new(),
    };
    let init = acp
        .call(
            "initialize",
            json!({"protocolVersion": 2, "info": {"name": "test", "version": "1"}, "capabilities": {}}),
        )
        .await;
    assert!(
        init["result"]["capabilities"]["session"]["mcp"]["acp"].is_object(),
        "{init}"
    );
    let new = acp
        .call(
            "session/new",
            json!({"cwd": "/workspace", "mcpServers": []}),
        )
        .await;
    assert_eq!(new["result"]["configOptions"][0]["category"], "model");
    acp.session = new["result"]["sessionId"].as_str().unwrap().to_string();

    let first = acp.prompt("first").await;
    assert_eq!(first["stopReason"], "end_turn", "{first}");
    let after_timeout = requests.lock().unwrap()[1].to_string();
    assert!(
        after_timeout.contains("started") && after_timeout.contains("in the background as task 1"),
        "{after_timeout}"
    );
    assert_eq!(
        container_output(&engine, &container, "ps | grep -c '[s]leep 311'; true")
            .await
            .trim(),
        "1"
    );

    acp.insert("second").await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    acp.send(
        json!({"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": acp.session}}),
    )
    .await;
    let cancelled = acp.until_idle().await;
    assert_eq!(cancelled["stopReason"], "cancelled", "{cancelled}");

    let third = acp.prompt("third").await;
    assert_eq!(third["stopReason"], "end_turn", "{third}");
    let last = requests.lock().unwrap()[3].to_string();
    assert!(last.contains("the command was killed"), "{last}");
    assert!(last.contains("Cancelled by user"), "{last}");
    for _ in 0..30 {
        let left = container_output(&engine, &container, "ps | grep -c '[s]leep 312'; true").await;
        if left.trim() == "0" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(
        container_output(&engine, &container, "ps | grep -c '[s]leep 312'; true")
            .await
            .trim(),
        "0"
    );

    acp.conn
        .call("workbench/destroy", json!({"workbenchId": "wb_1"}))
        .await;
    task.abort();
}
