mod agent;
mod config;
mod docker;
mod local;
mod provider;
mod rpc;
mod socket;
#[cfg(test)]
mod tests;

use std::path::PathBuf;

use tracing_subscriber::EnvFilter;

const DEFAULT_CONFIG: &str = "/etc/matara/workbench-provider.yaml";
const AGENT_EXECUTABLE: &str = "ducktory-agent";
const AGENT_EXECUTABLE_VARIABLE: &str = "DUCKTORY_AGENT";

fn agent_executable() -> PathBuf {
    if let Some(path) = std::env::var_os(AGENT_EXECUTABLE_VARIABLE) {
        return PathBuf::from(path);
    }
    std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(|dir| dir.join(AGENT_EXECUTABLE)))
        .unwrap_or_else(|| PathBuf::from(AGENT_EXECUTABLE))
}

pub(crate) fn log_filter(spec: Option<&str>) -> EnvFilter {
    let filter = spec
        .and_then(|spec| EnvFilter::try_new(spec).ok())
        .unwrap_or_else(|| EnvFilter::new("info"));
    ["tungstenite", "tokio_tungstenite"]
        .iter()
        .fold(filter, |filter, target| {
            filter.add_directive(format!("{target}=info").parse().expect("a directive"))
        })
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(log_filter(std::env::var("DUCKTORY_LOG").ok().as_deref()))
        .init();
    let path = std::env::args_os()
        .nth(1)
        .map_or_else(|| PathBuf::from(DEFAULT_CONFIG), PathBuf::from);
    let config = match config::Config::load(&path) {
        Ok(config) => config,
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(2);
        }
    };
    tracing::info!(matara_url = %config.matara_url, "ducktory-workbench-docker starting");
    let engine = match docker::Engine::connect() {
        Ok(engine) => engine,
        Err(e) => {
            eprintln!("cannot reach Docker: {e}");
            std::process::exit(2);
        }
    };
    let provider =
        provider::Provider::new(&config, std::sync::Arc::new(engine), agent_executable());
    let run = socket::run(
        provider,
        socket::Settings {
            url: config.matara_url,
            token_file: config.token_file,
            timing: socket::Timing::default(),
            tls: None,
        },
    );
    tokio::select! {
        result = run => {
            if let Err(e) = result {
                tracing::error!("{e}");
                std::process::exit(1);
            }
        }
        _ = tokio::signal::ctrl_c() => tracing::info!("stopping"),
    }
}
