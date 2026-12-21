mod server;

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::json;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::http::StatusCode;

use crate::config::Config;
use crate::provider::Provider;
use crate::socket::{self, Timing};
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
    let provider: Arc<Provider> = Provider::new(&config);
    let task = tokio::spawn(socket::run(
        provider,
        config.matara_url,
        config.token_file,
        timing(),
    ));
    Running {
        server,
        task,
        _dir: dir,
    }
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
