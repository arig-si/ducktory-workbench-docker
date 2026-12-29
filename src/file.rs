use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bollard::container::LogOutput;
use bollard::exec::{CreateExecOptions, StartExecOptions, StartExecResults};
use futures_util::StreamExt;
use futures_util::future::ready;
use futures_util::stream::BoxStream;

use crate::agent::MAX_FRAME;
use crate::command;
use crate::docker::{FileSpec, Ran, RunSpec, describe};

pub type Body = BoxStream<'static, Result<Vec<u8>, String>>;

const FILL: &str = r#"mkdir -p "$(dirname "$1")" && cat > "$2""#;
const KEEP: &str = r#"if [ "$(wc -c < "$2")" -ne "$3" ]; then echo "the file did not arrive whole" >&2; exit 1; fi; mv -fT "$2" "$1""#;
const DISCARD: &str = r#"rm -f "$1""#;
const SIZE: &str =
    r#"if [ ! -f "$1" ]; then echo "$2 is not a file" >&2; exit 1; fi; wc -c < "$1""#;
const FINISH_WITHIN: Duration = Duration::from_secs(60);
static NEXT_PART: AtomicU64 = AtomicU64::new(1);

#[derive(Default)]
struct Received {
    bytes: u64,
    error: Option<String>,
}

pub fn timed_out() -> String {
    "it took longer than timeoutMs".into()
}

fn from_working_folder(path: &str) -> String {
    if path.starts_with('/') {
        path.to_string()
    } else {
        format!("./{path}")
    }
}

async fn script(
    docker: &bollard::Docker,
    container_id: &str,
    script: &str,
    arguments: &[&str],
    within: Duration,
    stdin: Option<BoxStream<'static, Vec<u8>>>,
) -> Result<String, String> {
    let spec = RunSpec {
        container_id: container_id.to_string(),
        command: ["sh", "-c", script, "sh"]
            .iter()
            .chain(arguments)
            .map(|part| part.to_string())
            .collect(),
        stdin: None,
        env: Vec::new(),
        within,
    };
    match command::run_with(docker, &spec, stdin).await? {
        Ran::TimedOut => Err(timed_out()),
        Ran::Exited {
            exit_code: 0,
            stdout,
            ..
        } => Ok(stdout.text().0),
        Ran::Exited {
            exit_code, stderr, ..
        } => match stderr.text().0.trim() {
            "" => Err(format!("the command ended with exit code {exit_code}")),
            reason => Err(reason.to_string()),
        },
    }
}

pub async fn write(docker: &bollard::Docker, spec: &FileSpec, body: Body) -> Result<(), String> {
    let container = &spec.container_id;
    let path = from_working_folder(&spec.path);
    let part = format!(
        "{path}.{}-{}.part",
        std::process::id(),
        NEXT_PART.fetch_add(1, Ordering::Relaxed)
    );
    let received = Arc::new(Mutex::new(Received::default()));
    let stdin = body
        .scan(Arc::clone(&received), |received, chunk| {
            let mut received = received.lock().unwrap();
            ready(match chunk {
                Ok(bytes) => {
                    received.bytes += bytes.len() as u64;
                    Some(bytes)
                }
                Err(e) => {
                    received.error = Some(e);
                    None
                }
            })
        })
        .boxed();
    let filled = script(
        docker,
        container,
        FILL,
        &[&path, &part],
        spec.within,
        Some(stdin),
    )
    .await
    .map(|_| ());
    let (bytes, error) = {
        let mut received = received.lock().unwrap();
        (received.bytes.to_string(), received.error.take())
    };
    let written = match (filled, error) {
        (Ok(()), None) => {
            let arguments = [path.as_str(), &part, &bytes];
            script(docker, container, KEEP, &arguments, FINISH_WITHIN, None)
                .await
                .map(|_| ())
        }
        (_, Some(e)) | (Err(e), None) => Err(e),
    };
    if written.is_err()
        && let Err(e) = script(docker, container, DISCARD, &[&part], FINISH_WITHIN, None).await
    {
        tracing::warn!(error = %e, "cannot delete a file that did not arrive whole");
    }
    written
}

pub async fn read(docker: &bollard::Docker, spec: &FileSpec) -> Result<(u64, Body), String> {
    let path = from_working_folder(&spec.path);
    let size = script(
        docker,
        &spec.container_id,
        SIZE,
        &[&path, &spec.path],
        spec.within,
        None,
    )
    .await?;
    let size = size
        .trim()
        .parse()
        .map_err(|_| "the file's size is unreadable".to_string())?;
    let options = CreateExecOptions {
        attach_stdout: Some(true),
        attach_stderr: Some(true),
        cmd: Some(["cat", "--", &path].map(String::from).to_vec()),
        ..Default::default()
    };
    let created = docker
        .create_exec(&spec.container_id, options)
        .await
        .map_err(describe)?;
    let start = StartExecOptions {
        detach: false,
        tty: false,
        output_capacity: Some(MAX_FRAME),
    };
    let started = docker
        .start_exec(&created.id, Some(start))
        .await
        .map_err(describe)?;
    let StartExecResults::Attached { output, .. } = started else {
        return Err("Docker did not attach to the process".into());
    };
    let body = output
        .filter_map(|frame| {
            ready(match frame {
                Ok(LogOutput::StdOut { message }) => Some(Ok(message.to_vec())),
                Ok(LogOutput::StdErr { message }) => {
                    Some(Err(String::from_utf8_lossy(&message).trim().to_string()))
                }
                Ok(_) => None,
                Err(e) => Some(Err(describe(e))),
            })
        })
        .boxed();
    Ok((size, body))
}
