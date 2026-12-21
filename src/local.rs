use std::path::Path;
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::stream;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::sync::oneshot;

use crate::docker::{Exit, Process};

const PASSED_ON: [&str; 6] = [
    "DOCKER_HOST",
    "DOCKER_CERT_PATH",
    "DOCKER_TLS_VERIFY",
    "DOCKER_API_VERSION",
    "DUCKTORY_LOG",
    "SSL_CERT_FILE",
];

const OUTLIVES_STDOUT: Duration = Duration::from_secs(10);

pub fn spawn(executable: &Path, env: &[(String, String)]) -> Result<Process, String> {
    let mut command = tokio::process::Command::new(executable);
    command
        .env_clear()
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    for name in PASSED_ON {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    command.envs(env.iter().map(|(name, value)| (name, value)));
    let mut child = command
        .spawn()
        .map_err(|e| format!("cannot run {}: {e}", executable.display()))?;
    let stdin = child.stdin.take().ok_or("the agent has no stdin")?;
    let stdout = child.stdout.take().ok_or("the agent has no stdout")?;
    let stderr = child.stderr.take().ok_or("the agent has no stderr")?;
    tokio::spawn(async move {
        let mut lines = BufReader::new(stderr).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            tracing::debug!(stderr = %line, "the agent wrote to stderr");
        }
    });
    let (exit_tx, exit_rx) = oneshot::channel();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        tokio::select! {
            status = child.wait() => {
                let code = status.ok().and_then(|s| s.code()).map(i64::from);
                let _ = exit_tx.send(Exit::Gone(code));
            }
            _ = stop_rx => {
                let _ = child.kill().await;
            }
        }
    });
    let stdout = stream::unfold(stdout, |mut stdout| async move {
        let mut buffer = vec![0; 64 * 1024];
        match stdout.read(&mut buffer).await {
            Ok(0) => None,
            Ok(n) => {
                buffer.truncate(n);
                Some((Ok(buffer), stdout))
            }
            Err(e) => Some((Err(e.to_string()), stdout)),
        }
    })
    .boxed();
    Ok(Process {
        stdin: Box::pin(stdin),
        stdout,
        exit: Box::pin(async move {
            match tokio::time::timeout(OUTLIVES_STDOUT, exit_rx).await {
                Ok(Ok(exit)) => exit,
                _ => Exit::Running,
            }
        }),
        stop: Some(stop_tx),
    })
}
