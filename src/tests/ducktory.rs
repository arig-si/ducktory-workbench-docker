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
        json!([{"id": "gpt-5"}, {"id": "mini", "input": 0.5}])
    );
    assert_eq!(hello["api"], "chat");
    assert_eq!(hello["calls"], "7");
    assert_eq!(hello["timeout"], "7200");
    assert_eq!(hello["home"], "");

    conn.notify(
        "agent/message",
        json!({"workbenchId": "wb_1", "seq": 1, "message": "{\"hi\":1}"}),
    )
    .await;
    assert_eq!(client_message(&mut conn).await, (2, "{\"hi\":1}".into()));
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
    conn.call("workbench/destroy", json!({"workbenchId": "wb_1"}))
        .await;
    for _ in 0..50 {
        if !alive() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the agent is still running");
}
