mod docker;
mod fake_docker;
mod server;

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::json;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::http::StatusCode;

use crate::config::Config;
use crate::docker::Docker;
use crate::provider::Provider;
use crate::socket::{self, Timing};
use fake_docker::FakeDocker;
use server::Server;

fn timing() -> Timing {
    Timing {
        backoff_base: Duration::from_millis(40),
        backoff_max: Duration::from_millis(320),
        ping_every: Duration::from_millis(50),
        initialize_within: Duration::from_secs(5),
        replaced_wait: Duration::from_millis(400),
    }
}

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
    let (server, task, dir) = launch(name, token, docker.clone()).await;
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
    let server = Server::start().await;
    let dir = tempfile_dir::Dir::new(name);
    let token_file = dir.0.join("token");
    std::fs::write(&token_file, format!("{token}\n")).unwrap();
    let config = Config::parse(&format!(
        "matara_url: {}\ntoken_file: {}\noffers:\n  - {{name: general, labels: {{os: linux}}, capacity: 4, image: alpine:3}}\n",
        server.url,
        token_file.display()
    ))
    .unwrap();
    let provider: Arc<Provider> = Provider::new(&config, docker);
    let task = tokio::spawn(socket::run(
        provider,
        config.matara_url,
        config.token_file,
        timing(),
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
async fn a_connection_that_initialized_starts_the_waiting_over() {
    let run = start("reset", "t").await;
    for _ in 0..3 {
        let conn = run.server.accept().await;
        conn.drop_hard().await;
    }
    let mut conn = run.server.accept().await;
    conn.initialize().await;
    conn.call("offers/list", json!(null)).await;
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
async fn it_reconnects_at_once_when_it_was_too_slow_to_initialize() {
    let run = start("slow", "t").await;
    for _ in 0..3 {
        let conn = run.server.accept().await;
        conn.close(4000).await;
    }
    let mut conn = run.server.accept().await;
    conn.initialize().await;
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
    assert_eq!(next_step(&closed(Some(4000)), &t), Next::Immediately);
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
    json!({"workbenchId": id, "offer": offer})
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
    docker.preexisting(
        "wprv_01h455vb4pex5vsknk084sn02q",
        "wb_dead",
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
    let dead = list.iter().find(|w| w["workbenchId"] == "wb_dead").unwrap();
    assert_eq!(dead["state"], "failed");
    for i in 0..3 {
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
