mod agent;
mod command;
mod config;
mod docker;
mod file;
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

fn check_executable(config: &config::Config, executable: &std::path::Path) -> Result<(), String> {
    if config.harnesses.ducktory.is_some() && !executable.is_file() {
        return Err(format!(
            "harnesses.ducktory is configured but {} is not a file; put ducktory-agent beside the provider or set {AGENT_EXECUTABLE_VARIABLE}",
            executable.display()
        ));
    }
    Ok(())
}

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
    [
        "tungstenite",
        "tokio_tungstenite",
        "bollard",
        "bollard::docker",
        "reqwest",
        "hyper",
        "hyper_util",
        "h2",
    ]
    .iter()
    .fold(filter, |filter, target| {
        filter.add_directive(format!("{target}=info").parse().expect("a directive"))
    })
}

#[allow(deprecated)]
pub(crate) fn choose_tls_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

#[tokio::main]
async fn main() {
    choose_tls_provider();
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
    let executable = agent_executable();
    if let Err(e) = check_executable(&config, &executable) {
        tracing::error!("{e}");
        eprintln!("{e}");
        std::process::exit(2);
    }
    let provider = provider::Provider::new(
        &config,
        std::sync::Arc::new(engine),
        executable,
        reqwest::Client::new(),
    );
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

#[cfg(test)]
mod startup_tests {
    use super::*;

    const WITH_DUCKTORY: &str = "matara_url: ws://x\ntoken_file: /t\noffers:\n  - {name: a, capacity: 1, image: i}\nharnesses:\n  ducktory:\n    env_file: /e\n    base_url: http://m/v1\n    models: [m]\n";

    #[test]
    fn a_configured_ducktory_harness_needs_its_executable_at_startup() {
        let with = config::Config::parse(WITH_DUCKTORY).unwrap();
        let error =
            check_executable(&with, std::path::Path::new("/nope/ducktory-agent")).unwrap_err();
        assert!(error.contains("/nope/ducktory-agent") && error.contains("DUCKTORY_AGENT"));
        assert!(check_executable(&with, &std::env::current_exe().unwrap()).is_ok());
        let without = config::Config::parse(&WITH_DUCKTORY.replace("ducktory:", "other:").replace(
            "    env_file: /e\n    base_url: http://m/v1\n    models: [m]\n",
            "    command: [x]\n",
        ))
        .unwrap();
        assert!(check_executable(&without, std::path::Path::new("/nope")).is_ok());
    }
}
