use std::time::Duration;

use serde_json::json;

use super::{attach_params, client_message, ready_workbench, start};

async fn start_ducktory(conn: &mut super::server::Conn) {
    let answer = conn
        .call(
            "agent/start",
            json!({"workbenchId": "wb_1", "harness": "ducktory"}),
        )
        .await;
    assert_eq!(answer["result"], json!({}));
}

#[tokio::test]
async fn the_ducktory_agent_runs_beside_the_provider_with_its_settings_and_the_container() {
    let run = start("ducktory-start", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    start_ducktory(&mut conn).await;
    assert!(run.docker.execs.lock().unwrap().is_empty());
    conn.call("agent/attach", attach_params(0)).await;
    let (seq, hello) = client_message(&mut conn).await;
    assert_eq!(seq, 1);
    let hello: serde_json::Value = serde_json::from_str(&hello).unwrap();
    let container = run
        .docker
        .containers
        .lock()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        .clone();
    assert_eq!(hello["container"], container);
    assert_eq!(hello["key"], "sk-ducktory");
    assert_eq!(hello["base"], "https://models.example.com/v1");
    assert_eq!(
        hello["models"],
        json!([{"id": "gpt-5"}, {"id": "mini", "input": 0.5, "context_window": 400000}])
    );
    assert_eq!(hello["api"], "chat");
    assert_eq!(hello["calls"], "7");
    assert_eq!(hello["timeout"], "7200");
    assert_eq!(hello["home"], "");
    let sessions = run._dir.0.join("sessions").join("wb_1");
    assert_eq!(hello["sessions"], sessions.to_str().unwrap());
    assert!(sessions.is_dir());

    conn.notify(
        "agent/message",
        json!({"workbenchId": "wb_1", "seq": 1, "message": "{\"hi\":1}"}),
    )
    .await;
    assert_eq!(client_message(&mut conn).await, (2, "{\"hi\":1}".into()));
}

#[tokio::test]
async fn the_model_an_extension_offers_takes_the_place_of_the_configured_one() {
    let run = start("ducktory-inference", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    let mut params = json!({"workbenchId": "wb_1", "harness": "ducktory", "inference": {
        "path": "/ext/ai.ducktory.chatgpt/v1", "api": "responses", "key": "wi_1.signed",
        "model": {"id": "gpt-6-luna", "input": 0.1, "output": 0.5, "cachedRead": 0.01, "contextWindow": 272000}
    }});
    params["harness"] = json!("echo");
    let refused = conn.call("agent/start", params.clone()).await;
    assert_eq!(refused["error"]["code"], -32003);
    params["harness"] = json!("ducktory");
    let answer = conn.call("agent/start", params).await;
    assert_eq!(answer["result"], json!({}));
    conn.call("agent/attach", attach_params(0)).await;
    let (_, hello) = client_message(&mut conn).await;
    let hello: serde_json::Value = serde_json::from_str(&hello).unwrap();
    assert_eq!(hello["key"], "wi_1.signed");
    let base = hello["base"].as_str().unwrap();
    assert!(base.starts_with("http://127.0.0.1:") || base.starts_with("http://localhost:"));
    assert!(base.ends_with("/ext/ai.ducktory.chatgpt/v1"), "{base}");
    assert_eq!(hello["api"], "responses");
    assert_eq!(
        hello["models"],
        json!([{"id": "gpt-6-luna", "input": 0.1, "output": 0.5, "cached_read": 0.01, "context_window": 272000}])
    );
    assert_eq!(hello["calls"], "7");
}

#[tokio::test]
async fn destroying_the_workbench_stops_the_ducktory_agent() {
    let run = start("ducktory-destroy", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    start_ducktory(&mut conn).await;
    conn.call("agent/attach", attach_params(0)).await;
    client_message(&mut conn).await;
    let pid = std::fs::read_to_string(run._dir.0.join("pid"))
        .unwrap()
        .trim()
        .to_string();
    let alive = || {
        std::process::Command::new("kill")
            .args(["-0", &pid])
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap()
            .success()
    };
    assert!(alive());
    let sessions = run._dir.0.join("sessions").join("wb_1");
    std::fs::write(sessions.join("a-session"), "x").unwrap();
    conn.call("workbench/destroy", json!({"workbenchId": "wb_1"}))
        .await;
    assert!(!sessions.exists());
    for _ in 0..50 {
        if !alive() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the agent is still running");
}

#[tokio::test]
async fn an_agent_that_exited_is_replaced_and_what_it_left_in_the_container_is_ended() {
    let run = start("exited-replaced", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    let start_echo = json!({"workbenchId": "wb_1", "harness": "echo"});
    conn.call("agent/start", start_echo.clone()).await;
    conn.call("agent/attach", attach_params(0)).await;
    run.docker.finish(0, Some(3));
    let exited = conn.recv_json_without_acks().await;
    assert_eq!(exited["method"], "agent/exited");
    assert!(run.docker.restarts.lock().unwrap().is_empty());

    let answer = conn.call("agent/start", start_echo.clone()).await;
    assert_eq!(answer["result"], json!({}));
    assert_eq!(run.docker.execs.lock().unwrap().len(), 2);
    assert_eq!(run.docker.restarts.lock().unwrap().len(), 1);
    let answer = conn.call("agent/attach", attach_params(0)).await;
    assert_eq!(answer["result"], json!({"lastReceived": 0}));
    let again = conn.call("agent/start", start_echo).await;
    assert_eq!(again["result"], json!({}));
    assert_eq!(run.docker.execs.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn the_ducktory_agent_needs_an_api_key_and_says_so() {
    let dir = std::env::temp_dir().join(format!("ducktory-nokey-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let env_file = dir.join("d.env");
    std::fs::write(&env_file, "OTHER=1\n").unwrap();
    let config = crate::config::Config::parse(&format!(
        "matara_url: ws://x\ntoken_file: /t\noffers:\n  - {{name: a, capacity: 1, image: i}}\nharnesses:\n  ducktory:\n    env_file: {}\n    base_url: http://m/v1\n    models: [m]\n",
        env_file.display()
    ))
    .unwrap();
    let error = crate::provider::ducktory_env(
        config.harnesses.ducktory.as_ref().unwrap(),
        "c",
        std::path::Path::new("/s"),
        "ws://x",
        None,
    )
    .unwrap_err();
    assert!(
        error.contains("DUCKTORY_API_KEY") && error.contains("d.env"),
        "{error}"
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_workbench_id_that_is_not_a_folder_name_is_refused() {
    let config = crate::config::Config::parse(
        "matara_url: ws://x\ntoken_file: /t\noffers:\n  - {name: a, capacity: 1, image: i}\nharnesses:\n  ducktory:\n    env_file: /e\n    base_url: http://m/v1\n    models: [m]\n    data_dir: /var/s\n",
    )
    .unwrap();
    let ducktory = config.harnesses.ducktory.as_ref().unwrap();
    assert_eq!(
        crate::provider::data_dir(ducktory, "wb_1-a").unwrap(),
        std::path::PathBuf::from("/var/s/wb_1-a")
    );
    for bad in ["", "..", "a/b", "a b"] {
        assert!(crate::provider::data_dir(ducktory, bad).is_err(), "{bad}");
    }
}
