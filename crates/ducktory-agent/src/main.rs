use agent_client_protocol::{Agent, ConnectTo, Stdio};
use std::sync::Arc;
use tokio::sync::watch;

mod container;
mod cost;
mod error;
mod mcp;
mod outbox;
mod progress;
mod screen;
mod session;
mod settings;
mod tasks;
mod tools;
mod turn;
mod v2;

use settings::Settings;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let settings = Arc::new(Settings::from_env()?);
    let container = Arc::new(container::Container::connect(settings.container.clone())?);
    let bench = Arc::new(tools::Workbench {
        container: container.clone(),
        tasks: tasks::Tasks::new(container),
    });
    let shared = turn::Shared {
        settings,
        bench,
        cancel: Arc::new(watch::channel(0u64).0),
    };
    Agent
        .protocol_router()
        .with_v2(v2::agent(shared))
        .connect_to(Stdio::new())
        .await?;
    Ok(())
}
