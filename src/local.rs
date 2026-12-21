use std::path::Path;
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::stream;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::sync::oneshot;

use crate::docker::{Exit, Process};

const PASSED_ON: [&str; 15] = [
    "DOCKER_HOST",
    "DOCKER_CERT_PATH",
    "DOCKER_TLS_VERIFY",
    "DOCKER_API_VERSION",
    "DUCKTORY_LOG",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "HTTPS_PROXY",
    "HTTP_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "https_proxy",
    "http_proxy",
    "all_proxy",
    "no_proxy",
];

const OUTLIVES_STDOUT: Duration = Duration::from_secs(10);

fn inherited(
    get: impl Fn(&str) -> Option<std::ffi::OsString>,
) -> Vec<(&'static str, std::ffi::OsString)> {
    PASSED_ON
        .iter()
        .filter_map(|name| get(name).map(|value| (*name, value)))
        .collect()
}

pub fn spawn(executable: &Path, env: &[(String, String)]) -> Result<Process, String> {
    let mut command = tokio::process::Command::new(executable);
    command
        .env_clear()
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    command.envs(inherited(|name| std::env::var_os(name)));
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
            tracing::warn!(stderr = %line, "the Ducktory agent wrote to stderr");
        }
    });
    let (exit_tx, exit_rx) = oneshot::channel();
    let (stop_tx, stop_rx) = oneshot::channel::<oneshot::Sender<()>>();
    tokio::spawn(async move {
        tokio::select! {
            status = child.wait() => {
                let code = status.ok().and_then(|s| s.code()).map(i64::from);
                let _ = exit_tx.send(Exit::Gone(code));
            }
            done = stop_rx => {
                let _ = child.kill().await;
                if let Ok(done) = done {
                    let _ = done.send(());
                }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stopping_the_process_is_acknowledged_once_it_is_killed() {
        let process = spawn(Path::new("/bin/cat"), &[]).unwrap();
        let (done, ended) = oneshot::channel();
        process.stop.unwrap().send(done).unwrap();
        tokio::time::timeout(Duration::from_secs(5), ended)
            .await
            .unwrap()
            .unwrap();
    }

    #[test]
    fn docker_proxy_and_certificate_settings_reach_the_agent_and_nothing_else() {
        let environment = [
            ("DOCKER_HOST", "unix:///x"),
            ("HTTPS_PROXY", "http://proxy:3128"),
            ("NO_PROXY", "localhost"),
            ("SSL_CERT_DIR", "/certs"),
            ("AWS_SECRET_ACCESS_KEY", "secret"),
            ("HOME", "/home/me"),
        ];
        let got = inherited(|name| {
            environment
                .iter()
                .find(|(n, _)| *n == name)
                .map(|(_, v)| (*v).into())
        });
        let names: Vec<_> = got.iter().map(|(n, _)| *n).collect();
        assert_eq!(
            names,
            ["DOCKER_HOST", "SSL_CERT_DIR", "HTTPS_PROXY", "NO_PROXY"]
        );
    }
}
