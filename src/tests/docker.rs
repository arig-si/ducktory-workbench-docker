use std::sync::Arc;

use serde_json::json;

use super::{changed, create_params, http_answer, launch, start_with_files, write_params};
use crate::docker::{Docker, Engine};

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
async fn workbenches_are_containers_that_a_restarted_provider_finds_again() {
    let provider_id = format!("wprv_test{}", std::process::id());
    let engine = Arc::new(Engine::connect().unwrap());
    let _cleanup = Cleanup(engine.clone(), provider_id.clone());

    let (server, task, _dir) = launch("real-docker", "t", engine.clone()).await;
    let mut conn = server.accept().await;
    conn.initialize_as(&provider_id).await;
    let answer = conn
        .call("workbench/create", create_params("wb_real", "general"))
        .await;
    assert_eq!(answer["result"], json!({}));
    let w = changed(&mut conn).await;
    assert_eq!(w["state"], "ready", "{w}");
    let reference = w["reference"].as_str().unwrap().to_string();

    let found = engine.list(&provider_id).await.unwrap();
    assert_eq!(found.len(), 1);
    assert!(found[0].running);
    assert_eq!(
        format!("docker:{}", &found[0].container_id[..12]),
        reference
    );

    task.abort();
    let (server, task, _dir) = launch("real-docker-2", "t", engine.clone()).await;
    let mut conn = server.accept().await;
    conn.initialize_as(&provider_id).await;
    let listed = conn.call("workbench/list", json!(null)).await;
    assert_eq!(listed["result"]["workbenches"], json!([w]));

    let answer = conn
        .call("workbench/destroy", json!({"workbenchId": "wb_real"}))
        .await;
    assert_eq!(answer["result"], json!({}));
    assert!(engine.list(&provider_id).await.unwrap().is_empty());
    task.abort();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn an_image_that_cannot_be_pulled_fails_the_workbench() {
    let provider_id = format!("wprv_testbad{}", std::process::id());
    let engine = Arc::new(Engine::connect().unwrap());
    let _cleanup = Cleanup(engine.clone(), provider_id.clone());
    let spec = crate::docker::ContainerSpec {
        image: "registry.invalid/nothing:1".into(),
        labels: Default::default(),
        network: None,
        env: Vec::new(),
    };
    assert!(engine.create(&spec).await.is_err());
}

const SCRIPT: &str = r#"echo "key:$MODEL_KEY"; while read line; do [ "$line" = quit ] && exit 3; echo "echo:$line"; done"#;

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_script_stands_in_for_an_agent_inside_the_container() {
    let provider_id = format!("wprv_testagent{}", std::process::id());
    let engine = Arc::new(Engine::connect().unwrap());
    let _cleanup = Cleanup(engine.clone(), provider_id.clone());
    let command = format!("[sh, -c, '{SCRIPT}']");
    let (server, task, _dir) = super::launch_with(
        "real-agent",
        "t",
        engine.clone(),
        crate::agent::Limits::default(),
        &command,
    )
    .await;
    let mut conn = server.accept().await;
    conn.initialize_as(&provider_id).await;
    conn.call("workbench/create", create_params("wb_1", "general"))
        .await;
    let w = changed(&mut conn).await;
    assert_eq!(w["state"], "ready", "{w}");

    let answer = conn
        .call(
            "agent/start",
            json!({"workbenchId": "wb_1", "harness": "echo"}),
        )
        .await;
    assert_eq!(answer["result"], json!({}), "{answer}");
    let answer = conn
        .call(
            "agent/attach",
            json!({"workbenchId": "wb_1", "lastReceived": 0}),
        )
        .await;
    assert_eq!(answer["result"], json!({"lastReceived": 0}));
    let next = |m: serde_json::Value| (m["params"]["seq"].clone(), m["params"]["message"].clone());
    assert_eq!(
        next(conn.recv_json_without_acks().await),
        (json!(1), json!("key:sk-test"))
    );

    conn.notify(
        "agent/message",
        json!({"workbenchId": "wb_1", "seq": 1, "message": "{\"hello\":1}"}),
    )
    .await;
    assert_eq!(
        next(conn.recv_json_without_acks().await),
        (json!(2), json!("echo:{\"hello\":1}"))
    );

    conn.drop_hard().await;
    let mut conn = server.accept().await;
    conn.initialize_as(&provider_id).await;
    let answer = conn
        .call(
            "agent/attach",
            json!({"workbenchId": "wb_1", "lastReceived": 1}),
        )
        .await;
    assert_eq!(answer["result"], json!({"lastReceived": 1}));
    assert_eq!(
        next(conn.recv_json_without_acks().await),
        (json!(2), json!("echo:{\"hello\":1}"))
    );

    conn.notify(
        "agent/message",
        json!({"workbenchId": "wb_1", "seq": 2, "message": "quit"}),
    )
    .await;
    let exited = conn.recv_json_without_acks().await;
    assert_eq!(exited["method"], "agent/exited");
    assert_eq!(exited["params"]["exitCode"], 3);

    conn.call("workbench/destroy", json!({"workbenchId": "wb_1"}))
        .await;
    task.abort();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_restarted_provider_leaves_no_old_agent_process_in_the_container() {
    use crate::docker::{ExecSpec, Exit};
    use futures_util::StreamExt;

    let provider_id = format!("wprv_testrestart{}", std::process::id());
    let engine = Arc::new(Engine::connect().unwrap());
    let _cleanup = Cleanup(engine.clone(), provider_id.clone());
    let command = "[sh, -c, 'while read line; do :; done']";
    let (server, task, _dir) = super::launch_with(
        "real-restart",
        "t",
        engine.clone(),
        crate::agent::Limits::default(),
        command,
    )
    .await;
    let mut conn = server.accept().await;
    conn.initialize_as(&provider_id).await;
    conn.call("workbench/create", create_params("wb_1", "general"))
        .await;
    let w = changed(&mut conn).await;
    assert_eq!(w["state"], "ready", "{w}");
    conn.call(
        "agent/start",
        json!({"workbenchId": "wb_1", "harness": "echo"}),
    )
    .await;
    let container = engine.list(&provider_id).await.unwrap()[0]
        .container_id
        .clone();
    let alive = |engine: Arc<Engine>, container: String| async move {
        let spec = ExecSpec {
            container_id: container,
            command: vec![
                "sh".into(),
                "-c".into(),
                "ps | grep -q '[w]hile read'".into(),
            ],
            env: vec![],
        };
        let mut process = engine.exec(&spec).await.unwrap();
        while process.stdout.next().await.is_some() {}
        process.exit.await == Exit::Gone(Some(0))
    };
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(alive(engine.clone(), container.clone()).await);

    task.abort();
    let (server, task, _dir) = super::launch("real-restart-2", "t", engine.clone()).await;
    let mut conn = server.accept().await;
    conn.initialize_as(&provider_id).await;
    conn.call("workbench/list", json!(null)).await;
    assert!(!alive(engine.clone(), container).await);
    conn.call("workbench/destroy", json!({"workbenchId": "wb_1"}))
        .await;
    task.abort();
}

const CLAUDE_CODE_TAG: &str = "ducktory-workbench-claude-code:test";

fn build_claude_code_image() {
    let built = std::process::Command::new("docker")
        .args([
            "build",
            "--quiet",
            "-t",
            CLAUDE_CODE_TAG,
            "images/claude-code",
        ])
        .status()
        .unwrap();
    assert!(built.success());
}

#[tokio::test]
#[ignore = "needs Docker and builds the Claude Code image"]
async fn a_tool_put_in_local_bin_is_found_by_name_by_commands_and_agents() {
    build_claude_code_image();
    let provider_id = format!("wprv_testpath{}", std::process::id());
    let engine = Arc::new(Engine::connect().unwrap());
    let _cleanup = Cleanup(engine.clone(), provider_id.clone());
    let (server, task, _dir) = super::launch_on(
        super::server::Server::start().await,
        None,
        super::timing(),
        "real-path",
        "t",
        engine.clone(),
        crate::agent::Limits::default(),
        "[installed-tool]",
        CLAUDE_CODE_TAG,
    )
    .await;
    let mut conn = server.accept().await;
    conn.initialize_as(&provider_id).await;
    conn.call("workbench/create", create_params("wb_1", "general"))
        .await;
    let w = changed(&mut conn).await;
    assert_eq!(w["state"], "ready", "{w}");

    let exec = |command: serde_json::Value, stdin: &str| json!({"workbenchId": "wb_1", "command": command, "stdin": stdin, "timeoutMs": 20_000});
    let install = "set -e\nmkdir -p ~/.local/bin\nprintf '#!/bin/sh\\necho found\\n' > ~/.local/bin/installed-tool\nchmod +x ~/.local/bin/installed-tool\n";
    let answer = conn
        .call("workbench/exec", exec(json!(["sh", "-s"]), install))
        .await;
    assert_eq!(answer["result"]["exitCode"], 0, "{answer}");
    let answer = conn
        .call("workbench/exec", exec(json!(["installed-tool"]), ""))
        .await;
    assert_eq!(answer["result"]["stdout"], "found\n", "{answer}");

    conn.call(
        "agent/start",
        json!({"workbenchId": "wb_1", "harness": "echo"}),
    )
    .await;
    conn.call(
        "agent/attach",
        json!({"workbenchId": "wb_1", "lastReceived": 0}),
    )
    .await;
    let said = conn.recv_json_without_acks().await;
    assert_eq!(said["params"]["message"], "found", "{said}");

    conn.call("workbench/destroy", json!({"workbenchId": "wb_1"}))
        .await;
    task.abort();
}

#[tokio::test]
#[ignore = "needs Docker and builds the Claude Code image"]
async fn the_claude_code_adapter_in_a_workbench_declares_acp_mcp_servers() {
    build_claude_code_image();
    let provider_id = format!("wprv_testclaude{}", std::process::id());
    let engine = Arc::new(Engine::connect().unwrap());
    let _cleanup = Cleanup(engine.clone(), provider_id.clone());
    let (server, task, _dir) = super::launch_on(
        super::server::Server::start().await,
        None,
        super::timing(),
        "real-claude",
        "t",
        engine.clone(),
        crate::agent::Limits::default(),
        "[/opt/matara/bin/claude-agent-acp]",
        CLAUDE_CODE_TAG,
    )
    .await;
    let mut conn = server.accept().await;
    conn.initialize_as(&provider_id).await;
    conn.call("workbench/create", create_params("wb_1", "general"))
        .await;
    let w = changed(&mut conn).await;
    assert_eq!(w["state"], "ready", "{w}");
    conn.call(
        "agent/start",
        json!({"workbenchId": "wb_1", "harness": "echo"}),
    )
    .await;
    conn.call(
        "agent/attach",
        json!({"workbenchId": "wb_1", "lastReceived": 0}),
    )
    .await;
    let initialize = json!({"jsonrpc": "2.0", "id": 0, "method": "initialize",
        "params": {"protocolVersion": 2, "info": {"name": "test", "version": "1"}, "capabilities": {}}});
    conn.notify(
        "agent/message",
        json!({"workbenchId": "wb_1", "seq": 1, "message": initialize.to_string()}),
    )
    .await;
    let reply = conn.recv_json_without_acks().await;
    assert_eq!(reply["method"], "client/message", "{reply}");
    let answer: serde_json::Value =
        serde_json::from_str(reply["params"]["message"].as_str().unwrap()).unwrap();
    assert_eq!(answer["id"], 0);
    assert_eq!(answer["result"]["protocolVersion"], 2, "{answer}");
    assert!(
        answer["result"]["capabilities"]["session"]["mcp"]["acp"].is_object(),
        "{answer}"
    );
    conn.call("workbench/destroy", json!({"workbenchId": "wb_1"}))
        .await;
    task.abort();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn stopping_an_agent_ends_its_process_and_keeps_the_files_it_wrote() {
    use crate::docker::{ExecSpec, Exit};
    use futures_util::StreamExt;

    let provider_id = format!("wprv_teststop{}", std::process::id());
    let engine = Arc::new(Engine::connect().unwrap());
    let _cleanup = Cleanup(engine.clone(), provider_id.clone());
    let command = "[sh, -c, 'echo kept > /root/kept; while read line; do :; done']";
    let (server, task, _dir) = super::launch_with(
        "real-stop",
        "t",
        engine.clone(),
        crate::agent::Limits::default(),
        command,
    )
    .await;
    let mut conn = server.accept().await;
    conn.initialize_as(&provider_id).await;
    conn.call("workbench/create", create_params("wb_1", "general"))
        .await;
    let w = changed(&mut conn).await;
    assert_eq!(w["state"], "ready", "{w}");
    let start = json!({"workbenchId": "wb_1", "harness": "echo"});
    conn.call("agent/start", start.clone()).await;
    let container = engine.list(&provider_id).await.unwrap()[0]
        .container_id
        .clone();
    let run = |engine: Arc<Engine>, container: String, script: &'static str| async move {
        let spec = ExecSpec {
            container_id: container,
            command: vec!["sh".into(), "-c".into(), script.into()],
            env: vec![],
        };
        let mut process = engine.exec(&spec).await.unwrap();
        while process.stdout.next().await.is_some() {}
        process.exit.await == Exit::Gone(Some(0))
    };
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(
        run(
            engine.clone(),
            container.clone(),
            "ps | grep -q '[w]hile read'"
        )
        .await
    );

    let answer = conn
        .call("agent/stop", json!({"workbenchId": "wb_1"}))
        .await;
    assert_eq!(answer["result"], json!({}));
    assert!(
        !run(
            engine.clone(),
            container.clone(),
            "ps | grep -q '[w]hile read'"
        )
        .await
    );
    assert!(run(engine.clone(), container.clone(), "grep -q kept /root/kept").await);
    let answer = conn
        .call(
            "agent/attach",
            json!({"workbenchId": "wb_1", "lastReceived": 0}),
        )
        .await;
    assert_eq!(answer["error"]["code"], -32005);
    conn.call("agent/start", start).await;
    let answer = conn
        .call(
            "agent/attach",
            json!({"workbenchId": "wb_1", "lastReceived": 0}),
        )
        .await;
    assert_eq!(answer["result"], json!({"lastReceived": 0}));
    conn.call("workbench/destroy", json!({"workbenchId": "wb_1"}))
        .await;
    task.abort();
}

const NON_ROOT_IMAGE: &str = "ducktory-test-non-root";
const NON_ROOT_DOCKERFILE: &str = "FROM alpine:3\nRUN adduser -D agent && mkdir /workspace && chown agent /workspace\nUSER agent\nWORKDIR /workspace\n";

fn build_non_root_image() {
    use std::io::Write;
    use std::process::{Command, Stdio};

    let mut build = Command::new("docker")
        .args(["build", "--quiet", "--tag", NON_ROOT_IMAGE, "-"])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let mut stdin = build.stdin.take().unwrap();
    stdin.write_all(NON_ROOT_DOCKERFILE.as_bytes()).unwrap();
    drop(stdin);
    assert!(build.wait().unwrap().success());
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_command_runs_as_the_images_user_until_it_ends_or_times_out() {
    build_non_root_image();
    let provider_id = format!("wprv_testexec{}", std::process::id());
    let engine = Arc::new(Engine::connect().unwrap());
    let _cleanup = Cleanup(engine.clone(), provider_id.clone());
    let (server, task, _dir) = super::launch_on(
        super::server::Server::start().await,
        None,
        super::timing(),
        "real-exec",
        "t",
        engine.clone(),
        crate::agent::Limits::default(),
        "[/bin/agent]",
        NON_ROOT_IMAGE,
    )
    .await;
    let mut conn = server.accept().await;
    conn.initialize_as(&provider_id).await;
    conn.call("workbench/create", create_params("wb_1", "general"))
        .await;
    let w = changed(&mut conn).await;
    assert_eq!(w["state"], "ready", "{w}");

    let mut exec = async |command: &[&str], extra: serde_json::Value| {
        let mut params = json!({"workbenchId": "wb_1", "command": command, "timeoutMs": 20_000});
        for (name, value) in extra.as_object().unwrap() {
            params[name] = value.clone();
        }
        conn.call("workbench/exec", params).await
    };

    let answer = exec(
        &["sh", "-s"],
        json!({"stdin": "echo \"$A\"; id -un; pwd; echo \"$HOME\"; echo oops >&2; exit 7\n", "env": {"A": "from env"}}),
    )
    .await;
    assert_eq!(
        answer["result"],
        json!({"exitCode": 7, "stdout": "from env\nagent\n/workspace\n/home/agent\n", "stderr": "oops\n", "truncated": false}),
        "{answer}"
    );

    let answer = exec(&["cat"], json!({})).await;
    assert_eq!(answer["result"]["exitCode"], 0, "{answer}");
    let answer = exec(&["wc", "-c"], json!({"stdin": "x".repeat(3_000_000)})).await;
    assert_eq!(answer["result"]["stdout"], "3000000\n", "{answer}");

    let answer = exec(&["sh", "-c", "sleep 60 & echo started"], json!({})).await;
    assert_eq!(answer["result"]["stdout"], "started\n", "{answer}");
    let answer = exec(
        &["sh", "-c", "(sleep 1; echo late) & echo early"],
        json!({}),
    )
    .await;
    assert_eq!(answer["result"]["stdout"], "early\nlate\n", "{answer}");
    assert_eq!(answer["result"]["truncated"], false, "{answer}");
    let answer = exec(&["sh", "-c", "exec >&- 2>&-; sleep 1; exit 4"], json!({})).await;
    assert_eq!(answer["result"]["exitCode"], 4, "{answer}");

    let answer = exec(
        &["sh", "-c", "sleep 31 & sleep 32"],
        json!({"timeoutMs": 500}),
    )
    .await;
    assert_eq!(answer["error"]["code"], -32007, "{answer}");
    let answer = exec(&["sh", "-c", "ps | grep -c '[s]leep 3'"], json!({})).await;
    assert_eq!(answer["result"]["stdout"], "0\n", "{answer}");

    let answer = exec(&["no-such-command"], json!({})).await;
    assert_eq!(answer["result"]["exitCode"], 127, "{answer}");

    conn.call("workbench/destroy", json!({"workbenchId": "wb_1"}))
        .await;
    task.abort();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn a_file_arrives_whole_or_not_at_all() {
    build_non_root_image();
    let provider_id = format!("wprv_testfile{}", std::process::id());
    let engine = Arc::new(Engine::connect().unwrap());
    let _cleanup = Cleanup(engine.clone(), provider_id.clone());
    let (server, files, task, _dir) =
        start_with_files("real-file", engine.clone(), NON_ROOT_IMAGE).await;
    let mut conn = server.accept().await;
    conn.initialize_as(&provider_id).await;
    conn.call("workbench/create", create_params("wb_1", "general"))
        .await;
    changed(&mut conn).await;
    let from = files.file_url("/cat.png");
    let shell = |script: &str| json!({"workbenchId": "wb_1", "command": ["sh", "-c", script], "timeoutMs": 20_000});

    let body: Vec<u8> = (0..3_000_000u32).map(|n| (n % 251) as u8).collect();
    let (answer, _) = tokio::join!(
        conn.call("file/write", write_params(&from)),
        files.serve(http_answer("200 OK", body.len(), &body))
    );
    assert_eq!(answer["result"], json!({}), "{answer}");
    let seen = "cd /workspace/images; stat -c '%n %s %U' *; tail -c 3 cat.png | od -An -tu1";
    let whole = conn.call("workbench/exec", shell(seen)).await;
    let last = &body[body.len() - 3..];
    assert_eq!(
        whole["result"]["stdout"],
        format!(
            "cat.png 3000000 agent\n {:3} {:3} {:3}\n",
            last[0], last[1], last[2]
        ),
        "{whole}"
    );

    let (cut, _) = tokio::join!(
        conn.call("file/write", write_params(&from)),
        files.serve(http_answer("200 OK", body.len(), &body[..1_000_000]))
    );
    assert_eq!(cut["error"]["code"], -32008, "{cut}");
    assert_eq!(
        conn.call("workbench/exec", shell(seen)).await["result"],
        whole["result"]
    );

    let to = files.file_url("/back.png");
    let read =
        |path: &str| json!({"workbenchId": "wb_1", "path": path, "to": to, "timeoutMs": 20_000});
    let (answer, (_, sent)) = tokio::join!(
        conn.call("file/read", read("images/cat.png")),
        files.receive(http_answer("200 OK", 0, b""))
    );
    assert_eq!(answer["result"], json!({"bytes": 3_000_000}), "{answer}");
    assert!(sent == body, "the file did not come back as it was written");
    for (path, reason) in [
        ("images", "is not a file"),
        ("/etc/shadow", "Permission denied"),
    ] {
        let refused = conn.call("file/read", read(path)).await;
        assert_eq!(refused["error"]["code"], -32008, "{refused}");
        let data = refused["error"]["data"].as_str().unwrap();
        assert!(data.contains(reason), "{data}");
    }

    for (path, reason) in [
        ("/etc/cat.png", "Permission denied"),
        ("/workspace/images", "directory"),
    ] {
        let mut params = write_params(&from);
        params["path"] = json!(path);
        let (refused, _) = tokio::join!(
            conn.call("file/write", params),
            files.serve(http_answer("200 OK", 2, b"hi"))
        );
        assert_eq!(refused["error"]["code"], -32008, "{refused}");
        let data = refused["error"]["data"].as_str().unwrap();
        assert!(data.contains(reason), "{data}");
    }
    let left = conn
        .call(
            "workbench/exec",
            shell("find / -name '*.part' 2>/dev/null; true"),
        )
        .await;
    assert_eq!(left["result"]["stdout"], "", "{left}");

    conn.call("workbench/destroy", json!({"workbenchId": "wb_1"}))
        .await;
    task.abort();
}
