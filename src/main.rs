mod agent;
mod config;
mod docker;
mod provider;
mod rpc;
mod socket;
#[cfg(test)]
mod tests;

use std::path::PathBuf;

use tracing_subscriber::EnvFilter;

const DEFAULT_CONFIG: &str = "/etc/matara/workbench-provider.yaml";

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            EnvFilter::try_from_env("DUCKTORY_LOG").unwrap_or_else(|_| EnvFilter::new("info")),
        )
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
    let provider = provider::Provider::new(&config, std::sync::Arc::new(engine));
    let run = socket::run(
        provider,
        config.matara_url,
        config.token_file,
        socket::Timing::default(),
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
