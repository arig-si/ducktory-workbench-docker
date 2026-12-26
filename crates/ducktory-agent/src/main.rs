use agent_client_protocol::{Agent, ConnectTo, Stdio};
use std::sync::Arc;
use tokio::sync::watch;

mod container;
mod cost;
mod error;
mod mcp;
mod outbox;
mod progress;
mod session;
mod settings;
mod tools;
mod turn;
mod v1;
mod v2;

use settings::Settings;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let settings = Arc::new(Settings::from_env()?);
    let bench = Arc::new(tools::Workbench {
        container: Arc::new(container::Container::connect(settings.container.clone())?),
    });
    let shared = turn::Shared {
        settings,
        bench,
        cancel: Arc::new(watch::channel(0u64).0),
    };
    Agent
        .protocol_router()
        .with_v1(v1::agent(shared.clone()))
        .with_v2(v2::agent(shared))
        .connect_to(Stdio::new())
        .await?;
    Ok(())
}
