use std::sync::Arc;

use serde_json::json;

use super::{changed, create_params, launch};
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
    };
    assert!(engine.create(&spec).await.is_err());
}
