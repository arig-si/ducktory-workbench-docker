mod docker;
mod ducktory;
mod fake_docker;
mod real_agent;
mod server;

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::json;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::http::StatusCode;

use crate::agent::Limits;
use crate::config::Config;
use crate::docker::{Docker, Ran};
use crate::provider::Provider;
use crate::socket::{self, Timing};
use fake_docker::FakeDocker;
use server::Server;

fn timing() -> Timing {
    Timing {
        backoff_base: Duration::from_millis(40),
        backoff_max: Duration::from_millis(320),
        stable_after: Duration::from_millis(300),
        connect_within: Duration::from_secs(2),
        ping_every: Duration::from_millis(50),
        silence_limit: Duration::from_secs(5),
        initialize_within: Duration::from_secs(5),
        refusal_grace: Duration::from_millis(300),
        replaced_wait: Duration::from_millis(400),
    }
}

const STUB_AGENT: &str = r#"#!/bin/sh
echo $$ > "$(dirname "$0")/pid"
printf '{"container":"%s","key":"%s","base":"%s","models":%s,"api":"%s","calls":"%s","timeout":"%s","sessions":"%s","home":"%s"}\n' "$DUCKTORY_CONTAINER" "$DUCKTORY_API_KEY" "$DUCKTORY_BASE_URL" "$DUCKTORY_MODELS" "$DUCKTORY_API" "$DUCKTORY_MAX_MODEL_CALLS" "$DUCKTORY_TURN_TIMEOUT_SECONDS" "$DUCKTORY_DATA_DIR" "$HOME"
while read line; do echo "$line"; done
exit 4
"#;

struct Running {
    server: Server,
    docker: Arc<FakeDocker>,
    task: JoinHandle<Result<(), String>>,
    _dir: tempfile_dir::Dir,
}

mod tempfile_dir {
    pub struct Dir(pub std::path::PathBuf);
    impl Dir {
        pub fn new(name: &str) -> Dir {
            let path = std::env::temp_dir().join(format!("ducktory-{name}-{}", std::process::id()));
            std::fs::create_dir_all(&path).unwrap();
            Dir(path)
        }
    }
    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}

async fn start(name: &str, token: &str) -> Running {
    start_with(name, token, Arc::new(FakeDocker::default())).await
}

async fn start_with(name: &str, token: &str, docker: Arc<FakeDocker>) -> Running {
    start_limited(name, token, docker, Limits::default()).await
}

async fn start_limited(
    name: &str,
    token: &str,
    docker: Arc<FakeDocker>,
    limits: Limits,
) -> Running {
    let (server, task, dir) =
        launch_with(name, token, docker.clone(), limits, "[/bin/agent, --acp]").await;
    Running {
        server,
        docker,
        task,
        _dir: dir,
    }
}

async fn launch(
    name: &str,
    token: &str,
    docker: Arc<dyn Docker>,
) -> (Server, JoinHandle<Result<(), String>>, tempfile_dir::Dir) {
    launch_with(
        name,
        token,
        docker,
        Limits::default(),
        "[/bin/agent, --acp]",
    )
    .await
}

async fn launch_with(
    name: &str,
    token: &str,
    docker: Arc<dyn Docker>,
    limits: Limits,
    command: &str,
) -> (Server, JoinHandle<Result<(), String>>, tempfile_dir::Dir) {
    launch_on(
        Server::start().await,
        None,
        timing(),
        name,
        token,
        docker,
        limits,
        command,
        "alpine:3",
    )
    .await
}

fn http_client(tls: Option<&rustls::ClientConfig>) -> reqwest::Client {
    crate::choose_tls_provider();
    match tls {
        Some(tls) => reqwest::Client::builder()
            .tls_backend_preconfigured(tls.clone())
            .build()
            .unwrap(),
        None => reqwest::Client::new(),
    }
}

#[allow(clippy::too_many_arguments)]
async fn launch_on(
    server: Server,
    tls: Option<Arc<rustls::ClientConfig>>,
    timing: Timing,
    name: &str,
    token: &str,
    docker: Arc<dyn Docker>,
    limits: Limits,
    command: &str,
    image: &str,
) -> (Server, JoinHandle<Result<(), String>>, tempfile_dir::Dir) {
    let dir = tempfile_dir::Dir::new(name);
    let token_file = dir.0.join("token");
    std::fs::write(&token_file, format!("{token}\n")).unwrap();
    let env_file = dir.0.join("agent.env");
    std::fs::write(&env_file, "MODEL_KEY=sk-test\n").unwrap();
    let ducktory_env = dir.0.join("ducktory.env");
    std::fs::write(&ducktory_env, "DUCKTORY_API_KEY=sk-ducktory\n").unwrap();
    let stub = dir.0.join("ducktory-agent");
    std::fs::write(&stub, STUB_AGENT).unwrap();
    std::fs::set_permissions(&stub, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    let config = Config::parse(&format!(
        "matara_url: {}\ntoken_file: {}\noffers:\n  - {{name: general, labels: {{os: linux}}, capacity: 4, image: {}}}\nharnesses:\n  echo:\n    command: {}\n    env_file: {}\n  ducktory:\n    env_file: {}\n    base_url: https://models.example.com/v1\n    api: chat\n    models: [gpt-5, {{id: mini, input: 0.5, context_window: 400000}}]\n    max_model_calls: 7\n    data_dir: {}\n",
        server.url,
        token_file.display(),
        image,
        command,
        env_file.display(),
        ducktory_env.display(),
        dir.0.join("sessions").display()
    ))
    .unwrap();
    let provider: Arc<Provider> =
        Provider::with_limits(&config, docker, stub, http_client(tls.as_deref()), limits);
    let task = tokio::spawn(socket::run(
        provider,
        socket::Settings {
            url: config.matara_url,
            token_file: config.token_file,
            timing,
            tls,
        },
    ));
    (server, task, dir)
}

#[tokio::test]
async fn it_connects_with_the_token_initializes_and_lists_its_offers() {
    let run = start("connects", "s3cret").await;
    let mut conn = run.server.accept().await;
    assert_eq!(conn.authorization, "Bearer s3cret");
    conn.initialize().await;
    let answer = conn.call("offers/list", json!(null)).await;
    assert_eq!(
        answer["result"],
        json!({"offers": [{"name": "general", "labels": {"os": "linux"}, "capacity": 4}]})
    );
}

#[tokio::test]
async fn unknown_requests_are_answered_and_unknown_notifications_ignored() {
    let run = start("unknown", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    conn.notify("something/new", json!({})).await;
    let answer = conn.call("something/else", json!({})).await;
    assert_eq!(answer["error"]["code"], -32601);
    assert_eq!(answer["error"]["message"], "Method not found");
    conn.send_json(json!([])).await;
    let answer = conn.recv_json().await;
    assert_eq!(answer["error"]["code"], -32600);
    assert_eq!(answer["id"], json!(null));
}

#[tokio::test]
async fn it_pings_to_keep_the_connection_open() {
    let run = start("pings", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    conn.next_ping().await;
    conn.next_ping().await;
}

#[tokio::test]
async fn it_connects_again_waiting_longer_after_each_failed_attempt() {
    let run = start("backoff", "t").await;
    let mut times = Vec::new();
    for _ in 0..4 {
        let conn = run.server.accept().await;
        times.push(Instant::now());
        conn.drop_hard().await;
    }
    let gaps: Vec<_> = times.windows(2).map(|w| w[1] - w[0]).collect();
    assert!(gaps[0] >= Duration::from_millis(40), "{gaps:?}");
    assert!(gaps[1] >= Duration::from_millis(80), "{gaps:?}");
    assert!(gaps[2] >= Duration::from_millis(160), "{gaps:?}");
}

#[tokio::test]
async fn a_connection_that_closes_at_once_does_not_start_the_waiting_over() {
    let run = start("flapping", "t").await;
    let mut times = Vec::new();
    for _ in 0..4 {
        let mut conn = run.server.accept().await;
        conn.initialize().await;
        times.push(Instant::now());
        conn.close(1001).await;
    }
    let gaps: Vec<_> = times.windows(2).map(|w| w[1] - w[0]).collect();
    assert!(gaps[1] >= Duration::from_millis(80), "{gaps:?}");
    assert!(gaps[2] >= Duration::from_millis(160), "{gaps:?}");
}

#[tokio::test]
async fn a_connection_that_stayed_up_starts_the_waiting_over() {
    let run = start("reset", "t").await;
    for _ in 0..3 {
        let conn = run.server.accept().await;
        conn.drop_hard().await;
    }
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    conn.drop_hard().await;
    let before = Instant::now();
    run.server.accept().await;
    assert!(
        before.elapsed() < Duration::from_millis(150),
        "{:?}",
        before.elapsed()
    );
}

#[tokio::test]
async fn it_reconnects_soon_but_not_at_once_when_it_was_too_slow_to_initialize() {
    let run = start("slow", "t").await;
    for _ in 0..3 {
        let conn = run.server.accept().await;
        let closed = Instant::now();
        conn.close(4000).await;
        run.server.accept().await.close(4000).await;
        assert!(
            closed.elapsed() >= Duration::from_millis(40),
            "{:?}",
            closed.elapsed()
        );
    }
    let mut conn = run.server.accept().await;
    conn.initialize().await;
}

#[tokio::test]
async fn it_connects_again_after_a_refused_token_a_server_restart_and_a_silent_close() {
    let run = start("again", "t").await;
    for code in [4003, 1002, 1012] {
        let mut conn = run.server.accept().await;
        conn.initialize().await;
        conn.close(code).await;
    }
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    assert!(!run.task.is_finished());
}

#[tokio::test]
async fn it_stops_on_a_400_and_retries_after_a_500() {
    let run = start("statuses", "t").await;
    run.server
        .reject_with(Some(StatusCode::INTERNAL_SERVER_ERROR));
    run.server.accept_rejected().await;
    run.server.accept_rejected().await;
    run.server.reject_with(Some(StatusCode::BAD_REQUEST));
    run.server.accept_rejected().await;
    let result = tokio::time::timeout(Duration::from_secs(5), run.task)
        .await
        .expect("it should stop")
        .unwrap();
    assert!(result.unwrap_err().contains("400"));
}

#[tokio::test]
async fn it_waits_long_when_a_newer_connection_replaced_it() {
    let run = start("replaced", "t").await;
    let conn = run.server.accept().await;
    conn.close(4002).await;
    let before = Instant::now();
    run.server.accept().await;
    assert!(
        before.elapsed() >= Duration::from_millis(400),
        "{:?}",
        before.elapsed()
    );
}

#[tokio::test]
async fn it_stops_when_the_server_says_the_provider_is_at_fault() {
    for code in [1003, 1007, 1009, 4001] {
        let run = start("fault", "t").await;
        let conn = run.server.accept().await;
        conn.close(code).await;
        let result = tokio::time::timeout(Duration::from_secs(5), run.task)
            .await
            .expect("it should stop")
            .unwrap();
        assert!(result.unwrap_err().contains(&code.to_string()));
    }
}

#[tokio::test]
async fn a_refused_token_is_read_again_before_each_attempt() {
    let run = start("token", "old").await;
    run.server.reject_with(Some(StatusCode::UNAUTHORIZED));
    run.server.accept_rejected().await;
    std::fs::write(run._dir.0.join("token"), "new\n").unwrap();
    run.server.reject_with(None);
    let conn = run.server.accept().await;
    assert_eq!(conn.authorization, "Bearer new");
}

#[test]
fn closing_codes_decide_the_next_step() {
    use socket::{Ended, Next, next_step};
    let t = timing();
    let closed = |code| Ended::Closed {
        code,
        initialized: true,
    };
    assert_eq!(next_step(&closed(Some(1002)), &t), Next::Backoff);
    assert_eq!(next_step(&closed(None), &t), Next::Backoff);
    assert_eq!(
        next_step(&closed(Some(4000)), &t),
        Next::After(t.backoff_base)
    );
    assert_eq!(
        next_step(&closed(Some(4002)), &t),
        Next::After(t.replaced_wait)
    );
    assert_eq!(next_step(&closed(Some(4003)), &t), Next::Backoff);
    assert_eq!(next_step(&Ended::Rejected(401), &t), Next::Backoff);
    assert!(matches!(next_step(&closed(Some(1009)), &t), Next::Stop(_)));
    assert!(matches!(
        next_step(&Ended::Rejected(400), &t),
        Next::Stop(_)
    ));
}

fn create_params(id: &str, offer: &str) -> serde_json::Value {
    json!({"workbenchId": id, "offer": offer, "accessToken": "worker-token"})
}

async fn changed(conn: &mut server::Conn) -> serde_json::Value {
    let message = conn.recv_json().await;
    assert_eq!(message["method"], "workbench/changed");
    message["params"]["workbench"].clone()
}

#[tokio::test]
async fn a_workbench_is_answered_at_once_and_then_reported_ready() {
    let run = start("create", "t").await;
    *run.docker.delay.lock().unwrap() = Duration::from_millis(100);
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    let answer = conn
        .call("workbench/create", create_params("wb_1", "general"))
        .await;
    assert_eq!(answer["result"], json!({}));
    let listed = conn.call("workbench/list", json!(null)).await;
    assert_eq!(listed["result"]["workbenches"][0]["state"], "creating");
    let w = changed(&mut conn).await;
    assert_eq!(w["workbenchId"], "wb_1");
    assert_eq!(w["offer"], "general");
    assert_eq!(w["state"], "ready");
    let reference = w["reference"].as_str().unwrap();
    assert!(reference.starts_with("docker:") && reference.len() == "docker:".len() + 12);
    let listed = conn.call("workbench/list", json!(null)).await;
    assert_eq!(listed["result"]["workbenches"], json!([w]));
}

#[tokio::test]
async fn a_workbench_joins_the_configured_network_and_carries_the_configured_labels() {
    let server = Server::start().await;
    let dir = tempfile_dir::Dir::new("network");
    let token_file = dir.0.join("token");
    std::fs::write(&token_file, "s3cret\n").unwrap();
    let config = Config::parse(&format!(
        "matara_url: {}\ntoken_file: {}\noffers:\n  - {{name: general, capacity: 1, image: alpine:3}}\nworkbenches:\n  network: benches\n  labels: {{project: benches}}\n",
        server.url,
        token_file.display(),
    ))
    .unwrap();
    let docker = Arc::new(FakeDocker::default());
    let provider = Provider::new(&config, docker.clone(), "unused".into(), http_client(None));
    let task = tokio::spawn(socket::run(
        provider,
        socket::Settings {
            url: config.matara_url,
            token_file: config.token_file,
            timing: Timing::default(),
            tls: None,
        },
    ));
    let mut conn = server.accept().await;
    conn.initialize().await;
    conn.call("workbench/create", create_params("wb_1", "general"))
        .await;
    changed(&mut conn).await;
    let containers = docker.containers.lock().unwrap().clone();
    let (spec, _) = containers.values().next().unwrap();
    assert_eq!(spec.network.as_deref(), Some("benches"));
    assert_eq!(spec.labels["project"], "benches");
    assert_eq!(spec.labels[crate::docker::WORKBENCH_LABEL], "wb_1");
    task.abort();
}

#[tokio::test]
async fn a_repeated_create_makes_nothing_more() {
    let run = start("repeat", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    conn.call("workbench/create", create_params("wb_1", "general"))
        .await;
    changed(&mut conn).await;
    let answer = conn
        .call("workbench/create", create_params("wb_1", "general"))
        .await;
    assert_eq!(answer["result"], json!({}));
    assert_eq!(*run.docker.created.lock().unwrap(), 1);
}

#[tokio::test]
async fn create_fails_for_an_unknown_offer_and_for_no_capacity() {
    let run = start("capacity", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    let answer = conn
        .call("workbench/create", create_params("wb_x", "nope"))
        .await;
    assert_eq!(answer["error"]["code"], -32001);
    for i in 0..4 {
        let answer = conn
            .call(
                "workbench/create",
                create_params(&format!("wb_{i}"), "general"),
            )
            .await;
        assert_eq!(answer["result"], json!({}));
    }
    let answer = conn
        .call("workbench/create", create_params("wb_5", "general"))
        .await;
    assert_eq!(answer["error"]["code"], -32002);
    assert_eq!(answer["error"]["message"], "No capacity");
    let answer = conn
        .call("workbench/create", json!({"offer": "general"}))
        .await;
    assert_eq!(answer["error"]["code"], -32602);
}

#[tokio::test]
async fn a_workbench_has_the_address_of_matara_and_the_workers_token_in_its_environment() {
    let run = start("environment", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    let answer = conn
        .call(
            "workbench/create",
            json!({"workbenchId": "wb_1", "offer": "general"}),
        )
        .await;
    assert_eq!(answer["error"]["code"], -32602);
    conn.call("workbench/create", create_params("wb_1", "general"))
        .await;
    changed(&mut conn).await;
    let containers = run.docker.containers.lock().unwrap().clone();
    let (spec, _) = containers.values().next().unwrap();
    let host = run.server.url.strip_prefix("ws://").unwrap();
    let host = host.split('/').next().unwrap();
    assert_eq!(
        spec.env,
        [
            format!("MATARA_URL=http://{host}"),
            "MATARA_TOKEN=worker-token".to_string()
        ]
    );
}

#[tokio::test]
async fn a_workbench_that_cannot_be_made_is_reported_failed_and_frees_its_place() {
    let run = start("failed", "t").await;
    *run.docker.fail_with.lock().unwrap() = Some("pull access denied".into());
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    conn.call("workbench/create", create_params("wb_1", "general"))
        .await;
    let w = changed(&mut conn).await;
    assert_eq!(w["state"], "failed");
    assert_eq!(w["message"], "pull access denied");
    assert!(w.get("reference").is_none());
    *run.docker.fail_with.lock().unwrap() = None;
    for i in 2..6 {
        let answer = conn
            .call(
                "workbench/create",
                create_params(&format!("wb_{i}"), "general"),
            )
            .await;
        assert_eq!(answer["result"], json!({}), "{i}");
    }
}

#[tokio::test]
async fn destroy_removes_the_container_and_forgets_unknown_workbenches() {
    let run = start("destroy", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    conn.call("workbench/create", create_params("wb_1", "general"))
        .await;
    changed(&mut conn).await;
    let answer = conn
        .call("workbench/destroy", json!({"workbenchId": "wb_1"}))
        .await;
    assert_eq!(answer["result"], json!({}));
    assert!(run.docker.containers.lock().unwrap().is_empty());
    let listed = conn.call("workbench/list", json!(null)).await;
    assert_eq!(listed["result"]["workbenches"], json!([]));
    let answer = conn
        .call("workbench/destroy", json!({"workbenchId": "wb_nope"}))
        .await;
    assert_eq!(answer["result"], json!({}));
}

#[tokio::test]
async fn destroying_a_workbench_still_being_made_leaves_no_container() {
    let run = start("destroy-creating", "t").await;
    *run.docker.delay.lock().unwrap() = Duration::from_millis(150);
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    conn.call("workbench/create", create_params("wb_1", "general"))
        .await;
    conn.call("workbench/destroy", json!({"workbenchId": "wb_1"}))
        .await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(run.docker.containers.lock().unwrap().is_empty());
    let listed = conn.call("workbench/list", json!(null)).await;
    assert_eq!(listed["result"]["workbenches"], json!([]));
}

#[tokio::test]
async fn workbenches_are_found_again_in_docker_after_a_restart() {
    let docker = Arc::new(FakeDocker::default());
    let id = docker.preexisting("wprv_01h455vb4pex5vsknk084sn02q", "wb_old", "general", true);
    let stopped = docker.preexisting(
        "wprv_01h455vb4pex5vsknk084sn02q",
        "wb_stopped",
        "general",
        false,
    );
    docker.preexisting("wprv_someone_else", "wb_other", "general", true);
    let run = start_with("restart", "t", docker).await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    let listed = conn.call("workbench/list", json!(null)).await;
    let list = listed["result"]["workbenches"].as_array().unwrap().clone();
    assert_eq!(list.len(), 2);
    let old = list.iter().find(|w| w["workbenchId"] == "wb_old").unwrap();
    assert_eq!(old["state"], "ready");
    assert_eq!(old["reference"], format!("docker:{}", &id[..12]));
    let restarted = run.docker.restarts.lock().unwrap().clone();
    assert!(
        restarted.contains(&id) && restarted.contains(&stopped),
        "{restarted:?}"
    );
    assert!(!restarted.iter().any(|c| c.contains("someone")));
    for i in 0..2 {
        let answer = conn
            .call(
                "workbench/create",
                create_params(&format!("wb_{i}"), "general"),
            )
            .await;
        assert_eq!(answer["result"], json!({}), "{i}");
    }
    let answer = conn
        .call("workbench/create", create_params("wb_9", "general"))
        .await;
    assert_eq!(answer["error"]["code"], -32002);
}

#[tokio::test]
async fn a_container_that_stops_is_failed_but_keeps_its_place_and_one_that_vanishes_leaves() {
    let run = start("refresh", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    let container = run
        .docker
        .containers
        .lock()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        .clone();
    run.docker.set_running(&container, false);
    let listed = conn.call("workbench/list", json!(null)).await;
    assert_eq!(listed["result"]["workbenches"][0]["state"], "failed");
    assert_eq!(
        listed["result"]["workbenches"][0]["reference"],
        format!("docker:{}", &container[..12])
    );
    for i in 0..3 {
        conn.call(
            "workbench/create",
            create_params(&format!("wb_x{i}"), "general"),
        )
        .await;
    }
    let answer = conn
        .call("workbench/create", create_params("wb_y", "general"))
        .await;
    assert_eq!(answer["error"]["code"], -32002);
    run.docker.set_running(&container, true);
    let listed = conn.call("workbench/list", json!(null)).await;
    let first = listed["result"]["workbenches"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["workbenchId"] == "wb_1")
        .unwrap()
        .clone();
    assert_eq!(first["state"], "ready");
    run.docker.containers.lock().unwrap().remove(&container);
    let listed = conn.call("workbench/list", json!(null)).await;
    assert!(
        listed["result"]["workbenches"]
            .as_array()
            .unwrap()
            .iter()
            .all(|w| w["workbenchId"] != "wb_1")
    );
}

#[tokio::test]
async fn creating_destroying_and_creating_again_while_the_first_is_in_flight_leaks_nothing() {
    let run = start("recreate", "t").await;
    *run.docker.delay.lock().unwrap() = Duration::from_millis(200);
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    conn.call("workbench/create", create_params("wb_1", "general"))
        .await;
    conn.call("workbench/destroy", json!({"workbenchId": "wb_1"}))
        .await;
    conn.call("workbench/create", create_params("wb_1", "general"))
        .await;
    let w = changed(&mut conn).await;
    assert_eq!(w["state"], "ready");
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(run.docker.containers.lock().unwrap().len(), 1);
    let listed = conn.call("workbench/list", json!(null)).await;
    assert_eq!(listed["result"]["workbenches"], json!([w]));
}
#[tokio::test]
async fn workbenches_outlive_a_dropped_connection() {
    let run = start("outlive", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    conn.call("workbench/create", create_params("wb_1", "general"))
        .await;
    let w = changed(&mut conn).await;
    conn.drop_hard().await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    let listed = conn.call("workbench/list", json!(null)).await;
    assert_eq!(listed["result"]["workbenches"], json!([w]));
}

fn exec_params(extra: serde_json::Value) -> serde_json::Value {
    let mut params = json!({"workbenchId": "wb_1", "command": ["sh", "-s"], "timeoutMs": 1000});
    for (name, value) in extra.as_object().unwrap() {
        params[name] = value.clone();
    }
    params
}

#[tokio::test]
async fn a_command_runs_in_the_workbenchs_container_and_its_end_is_the_answer() {
    let run = start("exec", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;

    let mut stdout = crate::command::Tail::default();
    stdout.push(b"out");
    *run.docker.ran.lock().unwrap() = Some(Ran::Exited {
        exit_code: 3,
        stdout,
        stderr: Default::default(),
        unread: false,
    });
    let answer = conn
        .call(
            "workbench/exec",
            exec_params(json!({"stdin": "echo\n", "env": {"A": "1=2"}})),
        )
        .await;
    assert_eq!(
        answer["result"],
        json!({"exitCode": 3, "stdout": "out", "stderr": "", "truncated": false})
    );
    let spec = run.docker.runs.lock().unwrap()[0].clone();
    assert_eq!(spec.command, ["sh", "-s"]);
    assert_eq!(spec.stdin.as_deref(), Some(&b"echo\n"[..]));
    assert_eq!(spec.env, ["A=1=2"]);
    assert_eq!(spec.within, Duration::from_secs(1));

    *run.docker.ran.lock().unwrap() = Some(Ran::TimedOut);
    let answer = conn.call("workbench/exec", exec_params(json!({}))).await;
    assert_eq!(
        answer["error"],
        json!({"code": -32007, "message": "Command timed out"})
    );
}

#[tokio::test]
async fn exec_refuses_unfit_params_and_an_unknown_workbench() {
    let run = start("exec-refused", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;

    for extra in [
        json!({"command": []}),
        json!({"command": "ls"}),
        json!({"command": ["ls", 1]}),
        json!({"stdin": 1}),
        json!({"env": {"A": 1}}),
        json!({"env": {"A=B": "1"}}),
        json!({"timeoutMs": 0}),
        json!({"timeoutMs": 3_600_001}),
        json!({"timeoutMs": null}),
    ] {
        let answer = conn
            .call("workbench/exec", exec_params(extra.clone()))
            .await;
        assert_eq!(answer["error"]["code"], -32602, "{extra}");
    }
    let answer = conn
        .call(
            "workbench/exec",
            exec_params(json!({"workbenchId": "nope"})),
        )
        .await;
    assert_eq!(answer["error"]["code"], -32004);
    assert!(run.docker.runs.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_command_in_a_workbench_that_is_not_ready_is_an_internal_error() {
    let run = start("exec-not-ready", "t").await;
    *run.docker.fail_with.lock().unwrap() = Some("no such image".into());
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;

    let answer = conn.call("workbench/exec", exec_params(json!({}))).await;
    assert_eq!(answer["error"]["code"], -32603, "{answer}");
    assert!(run.docker.runs.lock().unwrap().is_empty());
}

#[tokio::test]
async fn destroying_a_workbench_makes_its_running_command_unknown() {
    let run = start("exec-destroyed", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;

    *run.docker.delay.lock().unwrap() = Duration::from_millis(300);
    conn.send_request(900, "workbench/exec", exec_params(json!({})))
        .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    conn.send_request(901, "workbench/destroy", json!({"workbenchId": "wb_1"}))
        .await;
    assert_eq!(conn.recv_json().await["id"], 901);
    let answer = conn.recv_json().await;
    assert_eq!(answer["id"], 900);
    assert_eq!(answer["error"]["code"], -32004);
}

async fn start_with_files(
    name: &str,
    docker: Arc<dyn Docker>,
    image: &str,
) -> (
    Server,
    Server,
    JoinHandle<Result<(), String>>,
    tempfile_dir::Dir,
) {
    let (files, tls) = Server::start_tls().await;
    let (server, task, dir) = launch_on(
        Server::start().await,
        Some(tls),
        timing(),
        name,
        "s3cret",
        docker,
        Limits::default(),
        "[/bin/agent]",
        image,
    )
    .await;
    (server, files, task, dir)
}

fn write_params(from: &str) -> serde_json::Value {
    json!({"workbenchId": "wb_1", "path": "images/cat.png", "from": from, "timeoutMs": 20_000})
}

fn http_answer(status: &str, length: usize, body: &[u8]) -> Vec<u8> {
    let head = format!("HTTP/1.1 {status}\r\ncontent-length: {length}\r\n\r\n");
    [head.as_bytes(), body].concat()
}

#[tokio::test]
async fn a_file_is_fetched_without_the_token_and_written_in_the_workbench() {
    let docker = Arc::new(FakeDocker::default());
    let (server, files, _task, _dir) = start_with_files("file", docker.clone(), "alpine:3").await;
    let mut conn = server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;

    let body = [0, 159, 146, 150, 255];
    let from = files.file_url("/cat.png?signature=abc");
    let (answer, request) = tokio::join!(
        conn.call("file/write", write_params(&from)),
        files.serve(http_answer("200 OK", body.len(), &body))
    );
    assert_eq!(answer["result"], json!({}), "{answer}");
    assert!(
        request.starts_with("GET /cat.png?signature=abc HTTP/1.1"),
        "{request}"
    );
    assert!(!request.contains("s3cret") && !request.to_lowercase().contains("authorization"));
    let written = docker.files.lock().unwrap().clone();
    assert_eq!(written, [("images/cat.png".to_string(), body.to_vec())]);
}

#[tokio::test]
async fn a_failed_transfer_says_why_without_the_address() {
    let docker = Arc::new(FakeDocker::default());
    let (server, files, _task, _dir) =
        start_with_files("file-failed", docker.clone(), "alpine:3").await;
    let mut conn = server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    let from = files.file_url("/cat.png?signature=abc");

    let (refused, _) = tokio::join!(
        conn.call("file/write", write_params(&from)),
        files.serve(http_answer("403 Forbidden", 0, b""))
    );
    assert_eq!(
        refused["error"],
        json!({"code": -32008, "message": "Transfer failed", "data": "the address answered 403 Forbidden"})
    );

    let (cut, _) = tokio::join!(
        conn.call("file/write", write_params(&from)),
        files.serve(http_answer("200 OK", 100, b"only this"))
    );
    assert_eq!(cut["error"]["code"], -32008, "{cut}");
    assert!(!cut.to_string().contains("signature"), "{cut}");

    let mut hurried = write_params(&from);
    hurried["timeoutMs"] = json!(200);
    let late = conn.call("file/write", hurried).await;
    assert_eq!(late["error"]["data"], "it took longer than timeoutMs");
    drop(files);
    let unreachable = conn.call("file/write", write_params(&from)).await;
    assert_eq!(unreachable["error"]["code"], -32008, "{unreachable}");
    assert!(
        !unreachable.to_string().contains("signature"),
        "{unreachable}"
    );
    assert!(docker.files.lock().unwrap().is_empty());
}

fn read_params(to: &str) -> serde_json::Value {
    json!({"workbenchId": "wb_1", "path": "candidates/a.jpg", "to": to, "timeoutMs": 20_000})
}

#[tokio::test]
async fn a_file_is_sent_from_the_workbench_without_the_token() {
    let docker = Arc::new(FakeDocker::default());
    let (server, files, _task, _dir) =
        start_with_files("file-read", docker.clone(), "alpine:3").await;
    let mut conn = server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    let body = vec![0, 159, 146, 150, 255];
    docker
        .readable
        .lock()
        .unwrap()
        .insert("candidates/a.jpg".into(), body.clone());

    let to = files.file_url("/a.jpg?signature=abc");
    let (answer, (request, sent)) = tokio::join!(
        conn.call("file/read", read_params(&to)),
        files.receive(http_answer("200 OK", 0, b""))
    );
    assert_eq!(answer["result"], json!({"bytes": 5}), "{answer}");
    assert!(
        request.starts_with("PUT /a.jpg?signature=abc HTTP/1.1"),
        "{request}"
    );
    assert!(!request.contains("s3cret") && !request.to_lowercase().contains("authorization"));
    assert_eq!(sent, body);
}

#[tokio::test]
async fn a_failed_file_read_says_why_without_the_address() {
    let docker = Arc::new(FakeDocker::default());
    let (server, files, _task, _dir) =
        start_with_files("file-read-failed", docker.clone(), "alpine:3").await;
    let mut conn = server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    let to = files.file_url("/a.jpg?signature=abc");

    let missing = conn.call("file/read", read_params(&to)).await;
    assert_eq!(
        missing["error"],
        json!({"code": -32008, "message": "Transfer failed", "data": "candidates/a.jpg is not a file"})
    );

    docker
        .readable
        .lock()
        .unwrap()
        .insert("candidates/a.jpg".into(), vec![1, 2, 3]);
    let (refused, _) = tokio::join!(
        conn.call("file/read", read_params(&to)),
        files.receive(http_answer("403 Forbidden", 0, b""))
    );
    assert_eq!(
        refused["error"]["data"],
        "the address answered 403 Forbidden"
    );

    drop(files);
    let unreachable = conn.call("file/read", read_params(&to)).await;
    assert_eq!(unreachable["error"]["code"], -32008, "{unreachable}");
    assert!(
        !unreachable.to_string().contains("signature"),
        "{unreachable}"
    );
}

#[tokio::test]
async fn a_file_read_refuses_unfit_params_and_an_unknown_workbench() {
    let run = start("file-read-refused", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;

    for (name, value) in [
        ("path", json!("")),
        ("to", json!("ftp://files.example/a.jpg")),
        ("to", json!("/files/7")),
        ("to", json!(null)),
        ("timeoutMs", json!(0)),
    ] {
        let mut params = read_params("https://files.example/a.jpg");
        params[name] = value;
        let answer = conn.call("file/read", params.clone()).await;
        assert_eq!(answer["error"]["code"], -32602, "{params}");
    }
    let mut params = read_params("https://files.example/a.jpg");
    params["workbenchId"] = json!("nope");
    let answer = conn.call("file/read", params).await;
    assert_eq!(answer["error"]["code"], -32004);
}

#[tokio::test]
async fn a_file_write_refuses_unfit_params_and_an_unknown_workbench() {
    let run = start("file-refused", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;

    for (name, value) in [
        ("path", json!("")),
        ("path", json!(null)),
        ("from", json!("ftp://files.example/cat.png")),
        ("from", json!("/files/7")),
        ("from", json!(null)),
        ("timeoutMs", json!(0)),
    ] {
        let mut params = write_params("https://files.example/cat.png");
        params[name] = value;
        let answer = conn.call("file/write", params.clone()).await;
        assert_eq!(answer["error"]["code"], -32602, "{params}");
    }
    let mut params = write_params("https://files.example/cat.png");
    params["workbenchId"] = json!("nope");
    let answer = conn.call("file/write", params).await;
    assert_eq!(answer["error"]["code"], -32004);
}

async fn ready_workbench(conn: &mut server::Conn) {
    conn.call("workbench/create", create_params("wb_1", "general"))
        .await;
    changed(conn).await;
}

fn attach_params(last: u64) -> serde_json::Value {
    json!({"workbenchId": "wb_1", "lastReceived": last})
}

async fn client_message(conn: &mut server::Conn) -> (u64, String) {
    let m = conn.recv_json().await;
    assert_eq!(m["method"], "client/message", "{m}");
    assert_eq!(m["params"]["workbenchId"], "wb_1");
    (
        m["params"]["seq"].as_u64().unwrap(),
        m["params"]["message"].as_str().unwrap().to_string(),
    )
}

#[tokio::test]
async fn an_agent_runs_the_harness_command_with_its_env_file() {
    let run = start("agent-start", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    let answer = conn
        .call(
            "agent/start",
            json!({"workbenchId": "wb_1", "harness": "echo"}),
        )
        .await;
    assert_eq!(answer["result"], json!({}));
    {
        let execs = run.docker.execs.lock().unwrap();
        assert_eq!(execs[0].command, ["/bin/agent", "--acp"]);
        assert_eq!(execs[0].env, ["MODEL_KEY=sk-test"]);
        assert!(
            run.docker
                .containers
                .lock()
                .unwrap()
                .contains_key(&execs[0].container_id)
        );
    }
    let answer = conn
        .call(
            "agent/start",
            json!({"workbenchId": "wb_1", "harness": "echo"}),
        )
        .await;
    assert_eq!(answer["result"], json!({}));
    assert_eq!(run.docker.execs.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn agent_start_fails_for_an_unsupported_harness_and_an_unknown_workbench() {
    let run = start("agent-errors", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    let answer = conn
        .call(
            "agent/start",
            json!({"workbenchId": "wb_1", "harness": "other"}),
        )
        .await;
    assert_eq!(answer["error"]["code"], -32003);
    assert_eq!(answer["error"]["message"], "Unsupported Harness");
    let answer = conn
        .call(
            "agent/start",
            json!({"workbenchId": "wb_x", "harness": "echo"}),
        )
        .await;
    assert_eq!(answer["error"]["code"], -32004);
    assert!(run.docker.execs.lock().unwrap().is_empty());
}

#[tokio::test]
async fn attach_fails_for_an_unknown_workbench_and_a_workbench_without_an_agent() {
    let run = start("attach-errors", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    let answer = conn.call("agent/attach", attach_params(0)).await;
    assert_eq!(answer["error"]["code"], -32004);
    ready_workbench(&mut conn).await;
    let answer = conn.call("agent/attach", attach_params(0)).await;
    assert_eq!(answer["error"]["code"], -32005);
}

#[tokio::test]
async fn messages_flow_both_ways_once_attached_and_the_exit_code_is_reported() {
    let run = start("flow", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    conn.call(
        "agent/start",
        json!({"workbenchId": "wb_1", "harness": "echo"}),
    )
    .await;
    run.docker.say(0, "{\"early\":true}\n");
    tokio::time::sleep(Duration::from_millis(50)).await;
    let answer = conn.call("agent/attach", attach_params(0)).await;
    assert_eq!(answer["result"], json!({"lastReceived": 0}));
    assert_eq!(
        client_message(&mut conn).await,
        (1, "{\"early\":true}".into())
    );
    run.docker.say(0, "{\"a\":1}\n{\"b\":2}\n");
    assert_eq!(client_message(&mut conn).await, (2, "{\"a\":1}".into()));
    assert_eq!(client_message(&mut conn).await, (3, "{\"b\":2}".into()));
    conn.notify(
        "agent/message",
        json!({"workbenchId": "wb_1", "seq": 1, "message": "{\"hi\":1}"}),
    )
    .await;
    conn.notify(
        "agent/message",
        json!({"workbenchId": "wb_1", "seq": 2, "message": "{\"hi\":2}"}),
    )
    .await;
    conn.notify(
        "agent/message",
        json!({"workbenchId": "wb_nope", "seq": 1, "message": "x"}),
    )
    .await;
    assert_eq!(run.docker.heard(0).await, "{\"hi\":1}\n");
    assert_eq!(run.docker.heard(0).await, "{\"hi\":2}\n");
    run.docker.finish(0, Some(3));
    let exited = conn.recv_json().await;
    assert_eq!(exited["method"], "agent/exited");
    assert_eq!(
        exited["params"],
        json!({"workbenchId": "wb_1", "exitCode": 3})
    );
}

#[tokio::test]
async fn nothing_flows_before_attach_and_an_out_of_order_message_closes_the_connection() {
    let run = start("no-flow", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    conn.call(
        "agent/start",
        json!({"workbenchId": "wb_1", "harness": "echo"}),
    )
    .await;
    run.docker.say(0, "one\n");
    conn.notify(
        "agent/message",
        json!({"workbenchId": "wb_1", "seq": 1, "message": "early"}),
    )
    .await;
    let answer = conn.call("offers/list", json!(null)).await;
    assert!(answer["result"].is_object());
    conn.call("agent/attach", attach_params(0)).await;
    assert_eq!(client_message(&mut conn).await.0, 1);
    conn.notify(
        "agent/message",
        json!({"workbenchId": "wb_1", "seq": 1, "message": "a"}),
    )
    .await;
    assert_eq!(run.docker.heard(0).await, "a\n");
    conn.notify(
        "agent/message",
        json!({"workbenchId": "wb_1", "seq": 1, "message": "dup"}),
    )
    .await;
    conn.notify(
        "agent/message",
        json!({"workbenchId": "wb_1", "seq": 3, "message": "gap"}),
    )
    .await;
    assert_eq!(conn.try_recv_json(Duration::from_secs(3)).await, None);
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    let answer = conn.call("agent/attach", attach_params(1)).await;
    assert_eq!(answer["result"], json!({"lastReceived": 1}));
    conn.notify(
        "agent/message",
        json!({"workbenchId": "wb_1", "seq": 2, "message": "b"}),
    )
    .await;
    assert_eq!(run.docker.heard(0).await, "b\n");
}
#[tokio::test]
async fn the_agent_outlives_the_connection_and_attach_replays_what_was_missed() {
    let run = start("replay", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    conn.call(
        "agent/start",
        json!({"workbenchId": "wb_1", "harness": "echo"}),
    )
    .await;
    conn.call("agent/attach", attach_params(0)).await;
    run.docker.say(0, "m1\nm2\n");
    client_message(&mut conn).await;
    client_message(&mut conn).await;
    conn.notify(
        "agent/message",
        json!({"workbenchId": "wb_1", "seq": 1, "message": "up"}),
    )
    .await;
    assert_eq!(run.docker.heard(0).await, "up\n");
    conn.drop_hard().await;

    run.docker.say(0, "m3\nm4\n");
    run.docker.finish(0, Some(0));
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    let answer = conn.call("agent/attach", attach_params(2)).await;
    assert_eq!(answer["result"], json!({"lastReceived": 1}));
    assert_eq!(client_message(&mut conn).await, (3, "m3".into()));
    assert_eq!(client_message(&mut conn).await, (4, "m4".into()));
    let exited = conn.recv_json().await;
    assert_eq!(
        exited["params"],
        json!({"workbenchId": "wb_1", "exitCode": 0})
    );
}

#[tokio::test]
async fn attach_says_messages_gone_when_a_needed_message_is_no_longer_kept() {
    let limits = Limits {
        messages: 3,
        bytes: 1 << 20,
        ..Limits::default()
    };
    let run = start_limited("gone", "t", Arc::default(), limits).await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    conn.call(
        "agent/start",
        json!({"workbenchId": "wb_1", "harness": "echo"}),
    )
    .await;
    run.docker.say(0, "1\n2\n3\n4\n5\n");
    tokio::time::sleep(Duration::from_millis(100)).await;
    let answer = conn.call("agent/attach", attach_params(1)).await;
    assert_eq!(answer["error"]["code"], -32006);
    assert_eq!(answer["error"]["message"], "Messages gone");
    let answer = conn.call("agent/attach", attach_params(2)).await;
    assert_eq!(answer["result"], json!({"lastReceived": 0}));
    assert_eq!(client_message(&mut conn).await, (3, "3".into()));
    assert_eq!(client_message(&mut conn).await, (4, "4".into()));
    assert_eq!(client_message(&mut conn).await, (5, "5".into()));
    let answer = conn.call("agent/attach", attach_params(9)).await;
    assert_eq!(answer["error"]["code"], -32602);
}

#[tokio::test]
async fn destroying_a_workbench_ends_its_agent_without_telling_the_server() {
    let run = start("destroy-agent", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    conn.call(
        "agent/start",
        json!({"workbenchId": "wb_1", "harness": "echo"}),
    )
    .await;
    conn.call("agent/attach", attach_params(0)).await;
    conn.call("workbench/destroy", json!({"workbenchId": "wb_1"}))
        .await;
    run.docker.finish(0, Some(137));
    assert_eq!(conn.try_recv_json(Duration::from_millis(300)).await, None);
    let answer = conn.call("agent/attach", attach_params(0)).await;
    assert_eq!(answer["error"]["code"], -32004);
    ready_workbench(&mut conn).await;
    let answer = conn.call("agent/attach", attach_params(0)).await;
    assert_eq!(answer["error"]["code"], -32005);
    conn.call(
        "agent/start",
        json!({"workbenchId": "wb_1", "harness": "echo"}),
    )
    .await;
    assert_eq!(run.docker.execs.lock().unwrap().len(), 2);
    let answer = conn.call("agent/attach", attach_params(0)).await;
    assert_eq!(answer["result"], json!({"lastReceived": 0}));
}
async fn launch_plain(
    server: Server,
    tls: Option<Arc<rustls::ClientConfig>>,
    timing: Timing,
    name: &str,
    token: &str,
    docker: Arc<dyn Docker>,
) -> (Server, JoinHandle<Result<(), String>>, tempfile_dir::Dir) {
    launch_on(
        server,
        tls,
        timing,
        name,
        token,
        docker,
        Limits::default(),
        "[/bin/agent, --acp]",
        "alpine:3",
    )
    .await
}

#[tokio::test]
async fn it_connects_over_tls() {
    let (server, tls) = Server::start_tls().await;
    let (server, _task, _dir) = launch_plain(
        server,
        Some(tls),
        timing(),
        "tls",
        "s3cret",
        Arc::new(FakeDocker::default()),
    )
    .await;
    let mut conn = server.accept().await;
    assert_eq!(conn.authorization, "Bearer s3cret");
    conn.initialize().await;
    let answer = conn.call("offers/list", json!(null)).await;
    assert_eq!(answer["result"]["offers"][0]["name"], "general");
}

#[tokio::test]
async fn it_answers_the_servers_ping() {
    let run = start("pong", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    conn.send_ping().await;
    assert_eq!(conn.next_pong().await, vec![7]);
}

#[tokio::test]
async fn a_connection_that_goes_silent_is_dropped() {
    let mut t = timing();
    t.silence_limit = Duration::from_millis(300);
    t.ping_every = Duration::from_secs(60);
    let (server, _task, _dir) = launch_plain(
        Server::start().await,
        None,
        t,
        "silent",
        "t",
        Arc::new(FakeDocker::default()),
    )
    .await;
    let mut conn = server.accept().await;
    conn.initialize().await;
    let silent_since = Instant::now();
    let _again = server.accept().await;
    assert!(silent_since.elapsed() >= Duration::from_millis(300));
    drop(conn);
}

#[tokio::test]
async fn a_server_that_never_completes_the_upgrade_is_given_up_on() {
    let mut t = timing();
    t.connect_within = Duration::from_millis(200);
    let (server, _task, _dir) = launch_plain(
        Server::start().await,
        None,
        t,
        "no-upgrade",
        "t",
        Arc::new(FakeDocker::default()),
    )
    .await;
    let first = server.accept_tcp().await;
    let _second = server.accept_tcp().await;
    drop(first);
}

#[tokio::test]
async fn a_request_before_initialize_is_answered_with_an_error() {
    let run = start("early", "t").await;
    let mut conn = run.server.accept().await;
    let init = conn.recv_json().await;
    conn.send_json(json!({"jsonrpc": "2.0", "id": 9, "method": "offers/list"}))
        .await;
    let early = conn.recv_json().await;
    assert_eq!(early["id"], 9);
    assert_eq!(early["error"]["code"], -32600);
    conn.send_json(json!({"jsonrpc": "2.0", "id": init["id"], "result": {
        "protocolVersion": 1, "workbenchProvider": {"id": "wprv_x", "name": "home"}}}))
        .await;
    let answer = conn.call("offers/list", json!(null)).await;
    assert!(answer["result"].is_object());
}

#[tokio::test]
async fn a_broken_reply_from_the_server_gets_no_answer() {
    let run = start("broken", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    conn.send_json(
        json!({"jsonrpc": "2.0", "id": 5, "result": {}, "error": {"code": 1, "message": "x"}}),
    )
    .await;
    conn.send_json(json!({"jsonrpc": "2.0", "id": 6, "result": {}}))
        .await;
    assert_eq!(conn.try_recv_json(Duration::from_millis(300)).await, None);
}

#[tokio::test]
async fn an_initialize_error_is_handled_when_it_arrives() {
    let run = start("init-error", "t").await;
    let mut conn = run.server.accept().await;
    let init = conn.recv_json().await;
    conn.send_json(json!({"jsonrpc": "2.0", "id": init["id"], "error": {
        "code": -32000, "message": "Unsupported protocol version", "data": {"supported": [2]}}}))
        .await;
    conn.close(4001).await;
    let result = tokio::time::timeout(Duration::from_secs(5), run.task)
        .await
        .expect("it should stop")
        .unwrap();
    assert!(result.unwrap_err().contains("4001"));
}

#[tokio::test]
async fn an_initialize_result_without_a_provider_is_not_a_connection() {
    let run = start("init-bad", "t").await;
    let mut conn = run.server.accept().await;
    let init = conn.recv_json().await;
    conn.send_json(json!({"jsonrpc": "2.0", "id": init["id"], "result": {"protocolVersion": 1}}))
        .await;
    conn.send_json(json!({"jsonrpc": "2.0", "id": 9, "method": "offers/list"}))
        .await;
    let answer = conn.recv_json().await;
    assert_eq!(answer["error"]["code"], -32600);
    let started = Instant::now();
    run.server.accept().await;
    assert!(started.elapsed() < Duration::from_secs(3));
}

#[test]
fn the_websocket_libraries_never_log_below_info() {
    use std::io::Write;
    use tracing_subscriber::fmt::MakeWriter;

    #[derive(Clone, Default)]
    struct Sink(Arc<std::sync::Mutex<Vec<u8>>>);
    impl Write for Sink {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl<'a> MakeWriter<'a> for Sink {
        type Writer = Sink;
        fn make_writer(&'a self) -> Sink {
            self.clone()
        }
    }

    let sink = Sink::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(sink.clone())
        .with_env_filter(crate::log_filter(Some("trace")))
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        tracing::trace!(target: "tungstenite::handshake::client", "authorization: Bearer secret");
        tracing::debug!(target: "tokio_tungstenite", "authorization: Bearer secret");
        tracing::debug!(target: "reqwest::connect", "https://files.example/?signature=secret");
        tracing::trace!(target: "hyper_util::client", "https://files.example/?signature=secret");
        tracing::trace!(target: "ducktory_workbench_docker", "kept");
    });
    let logged = String::from_utf8(sink.0.lock().unwrap().clone()).unwrap();
    assert!(
        logged.contains("kept") && !logged.contains("secret"),
        "{logged}"
    );
}

#[tokio::test]
async fn a_message_sent_right_after_the_attach_reply_is_delivered() {
    let run = start("attach-race", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    conn.call(
        "agent/start",
        json!({"workbenchId": "wb_1", "harness": "echo"}),
    )
    .await;
    let answer = conn.call("agent/attach", attach_params(0)).await;
    assert!(answer["result"].is_object());
    conn.notify(
        "agent/message",
        json!({"workbenchId": "wb_1", "seq": 1, "message": "m1"}),
    )
    .await;
    assert_eq!(run.docker.heard(0).await, "m1\n");
    conn.drop_hard().await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    let answer = conn.call("agent/attach", attach_params(0)).await;
    assert_eq!(answer["result"], json!({"lastReceived": 1}));
}

#[tokio::test]
async fn a_message_with_a_newline_is_one_line_for_the_agent() {
    let run = start("newline", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    conn.call(
        "agent/start",
        json!({"workbenchId": "wb_1", "harness": "echo"}),
    )
    .await;
    conn.call("agent/attach", attach_params(0)).await;
    conn.notify(
        "agent/message",
        json!({"workbenchId": "wb_1", "seq": 1, "message": "{\"a\":\n1}"}),
    )
    .await;
    assert_eq!(run.docker.heard(0).await, "{\"a\": 1}\n");
}

#[tokio::test]
async fn a_message_for_a_workbench_without_an_agent_is_ignored() {
    let run = start("no-agent", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    conn.notify(
        "agent/message",
        json!({"workbenchId": "wb_1", "seq": 1, "message": "x"}),
    )
    .await;
    conn.notify(
        "agent/message",
        json!({"workbenchId": "wb_none", "seq": 1, "message": "x"}),
    )
    .await;
    let answer = conn.call("offers/list", json!(null)).await;
    assert!(answer["result"].is_object());
}

#[tokio::test]
async fn a_line_too_big_for_one_frame_is_dropped_and_never_kept() {
    let run = start("big-line", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    conn.call(
        "agent/start",
        json!({"workbenchId": "wb_1", "harness": "echo"}),
    )
    .await;
    conn.call("agent/attach", attach_params(0)).await;
    run.docker.say(0, &format!("{}\n", "\"".repeat(4_500_000)));
    run.docker.say(0, "small\n");
    assert_eq!(client_message(&mut conn).await, (1, "small".into()));
    conn.drop_hard().await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    conn.call("agent/attach", attach_params(0)).await;
    assert_eq!(client_message(&mut conn).await, (1, "small".into()));
}

#[tokio::test]
async fn the_byte_limit_evicts_old_messages() {
    let limits = Limits {
        messages: 100,
        bytes: 10,
        ..Limits::default()
    };
    let run = start_limited("bytes", "t", Arc::default(), limits).await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    conn.call(
        "agent/start",
        json!({"workbenchId": "wb_1", "harness": "echo"}),
    )
    .await;
    run.docker.say(0, "aaaa\nbbbb\ncccc\n");
    tokio::time::sleep(Duration::from_millis(100)).await;
    let answer = conn.call("agent/attach", attach_params(0)).await;
    assert_eq!(answer["error"]["code"], -32006);
    conn.call("agent/attach", attach_params(1)).await;
    assert_eq!(client_message(&mut conn).await, (2, "bbbb".into()));
    assert_eq!(client_message(&mut conn).await, (3, "cccc".into()));
}

async fn assert_agent_lost(run: &Running, conn: &mut server::Conn) {
    let exited = conn.recv_json().await;
    assert_eq!(exited["method"], "agent/exited");
    assert_eq!(exited["params"], json!({"workbenchId": "wb_1"}));
    assert_eq!(run.docker.restarts.lock().unwrap().len(), 1);
    let answer = conn.call("agent/attach", attach_params(0)).await;
    assert_eq!(answer["error"]["code"], -32005);
    let answer = conn
        .call(
            "agent/start",
            json!({"workbenchId": "wb_1", "harness": "echo"}),
        )
        .await;
    assert_eq!(answer["result"], json!({}));
    assert_eq!(run.docker.execs.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn an_agent_whose_stdout_fails_is_ended_and_removed() {
    let run = start("stdout-error", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    conn.call(
        "agent/start",
        json!({"workbenchId": "wb_1", "harness": "echo"}),
    )
    .await;
    conn.call("agent/attach", attach_params(0)).await;
    run.docker.fail_stdout(0);
    assert_agent_lost(&run, &mut conn).await;
}

#[tokio::test]
async fn an_agent_that_closes_stdout_but_keeps_running_is_ended_and_removed() {
    let run = start("still-running", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    conn.call(
        "agent/start",
        json!({"workbenchId": "wb_1", "harness": "echo"}),
    )
    .await;
    conn.call("agent/attach", attach_params(0)).await;
    run.docker.finish_running(0);
    assert_agent_lost(&run, &mut conn).await;
}

#[tokio::test]
async fn an_agent_whose_stdin_breaks_is_ended_and_removed() {
    let run = start("stdin-error", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    conn.call(
        "agent/start",
        json!({"workbenchId": "wb_1", "harness": "echo"}),
    )
    .await;
    conn.call("agent/attach", attach_params(0)).await;
    run.docker.break_stdin(0);
    conn.notify(
        "agent/message",
        json!({"workbenchId": "wb_1", "seq": 1, "message": "x"}),
    )
    .await;
    assert_agent_lost(&run, &mut conn).await;
}

#[tokio::test]
async fn stopping_an_agent_restarts_the_container_and_keeps_the_workbench() {
    let run = start("stop-agent", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    conn.call(
        "agent/start",
        json!({"workbenchId": "wb_1", "harness": "echo"}),
    )
    .await;
    conn.call("agent/attach", attach_params(0)).await;
    run.docker.say(0, "{\"a\":1}\n");
    assert_eq!(client_message(&mut conn).await, (1, "{\"a\":1}".into()));
    let restarts = run.docker.restarts.lock().unwrap().len();
    let answer = conn
        .call("agent/stop", json!({"workbenchId": "wb_1"}))
        .await;
    assert_eq!(answer["result"], json!({}));
    assert_eq!(run.docker.restarts.lock().unwrap().len(), restarts + 1);
    assert_eq!(run.docker.containers.lock().unwrap().len(), 1);
    run.docker.finish(0, Some(137));
    assert_eq!(conn.try_recv_json(Duration::from_millis(300)).await, None);
    let answer = conn.call("agent/attach", attach_params(0)).await;
    assert_eq!(answer["error"]["code"], -32005);
    let listed = conn.call("workbench/list", json!({})).await;
    assert_eq!(listed["result"]["workbenches"][0]["state"], "ready");
    conn.call(
        "agent/start",
        json!({"workbenchId": "wb_1", "harness": "echo"}),
    )
    .await;
    assert_eq!(run.docker.execs.lock().unwrap().len(), 2);
    let answer = conn.call("agent/attach", attach_params(0)).await;
    assert_eq!(answer["result"], json!({"lastReceived": 0}));
    run.docker.say(1, "{\"b\":2}\n");
    assert_eq!(client_message(&mut conn).await, (1, "{\"b\":2}".into()));
    conn.notify(
        "agent/message",
        json!({"workbenchId": "wb_1", "seq": 1, "message": "{\"hi\":1}"}),
    )
    .await;
    assert_eq!(run.docker.heard(1).await, "{\"hi\":1}\n");
}

#[tokio::test]
async fn stopping_a_workbench_without_an_agent_succeeds_and_an_unknown_one_fails() {
    let run = start("stop-none", "t").await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    let answer = conn
        .call("agent/stop", json!({"workbenchId": "wb_x"}))
        .await;
    assert_eq!(answer["error"]["code"], -32004);
    ready_workbench(&mut conn).await;
    let answer = conn
        .call("agent/stop", json!({"workbenchId": "wb_1"}))
        .await;
    assert_eq!(answer["result"], json!({}));
    assert!(run.docker.restarts.lock().unwrap().is_empty());
}

async fn started_agent(name: &str, ack_interval: Duration) -> (Running, server::Conn) {
    let limits = Limits {
        ack_interval,
        ..Limits::default()
    };
    let run = start_limited(name, "t", Arc::default(), limits).await;
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    ready_workbench(&mut conn).await;
    conn.call(
        "agent/start",
        json!({"workbenchId": "wb_1", "harness": "echo"}),
    )
    .await;
    conn.call("agent/attach", attach_params(0)).await;
    (run, conn)
}

#[tokio::test]
async fn received_agent_messages_are_acknowledged_at_most_once_per_interval() {
    let (_run, mut conn) = started_agent("ack-out", Duration::from_millis(300)).await;
    for seq in 1..=3 {
        conn.notify(
            "agent/message",
            json!({"workbenchId": "wb_1", "seq": seq, "message": "x"}),
        )
        .await;
    }
    let ack = conn.recv_json().await;
    assert_eq!(ack["method"], "messages/ack");
    assert_eq!(
        ack["params"],
        json!({"workbenchId": "wb_1", "lastReceived": 3})
    );
    assert_eq!(conn.try_recv_json(Duration::from_millis(600)).await, None);
    conn.notify(
        "agent/message",
        json!({"workbenchId": "wb_1", "seq": 4, "message": "y"}),
    )
    .await;
    let ack = conn.recv_json().await;
    assert_eq!(ack["params"]["lastReceived"], 4);
}

#[tokio::test]
async fn an_ack_from_the_server_drops_the_client_messages_it_confirms() {
    let (run, mut conn) = started_agent("ack-in", Duration::from_secs(1)).await;
    run.docker.say(0, "m1\nm2\nm3\n");
    for _ in 0..3 {
        client_message(&mut conn).await;
    }
    conn.notify(
        "messages/ack",
        json!({"workbenchId": "wb_1", "lastReceived": 99}),
    )
    .await;
    conn.notify(
        "messages/ack",
        json!({"workbenchId": "wb_nope", "lastReceived": 1}),
    )
    .await;
    conn.notify(
        "messages/ack",
        json!({"workbenchId": "wb_1", "lastReceived": 2}),
    )
    .await;
    conn.drop_hard().await;

    let mut conn = run.server.accept().await;
    conn.initialize().await;
    let answer = conn.call("agent/attach", attach_params(0)).await;
    assert_eq!(answer["error"]["code"], -32006);
    let answer = conn.call("agent/attach", attach_params(2)).await;
    assert_eq!(answer["result"], json!({"lastReceived": 0}));
    assert_eq!(client_message(&mut conn).await, (3, "m3".into()));
}
