use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::future::ready;
use futures_util::stream::BoxStream;

use crate::command;
use crate::docker::{FileSpec, Ran, RunSpec};

pub type Body = BoxStream<'static, Result<Vec<u8>, String>>;

const FILL: &str = r#"mkdir -p "$(dirname "$1")" && cat > "$2""#;
const KEEP: &str = r#"if [ "$(wc -c < "$2")" -ne "$3" ]; then echo "the file did not arrive whole" >&2; exit 1; fi; mv -fT "$2" "$1""#;
const DISCARD: &str = r#"rm -f "$1""#;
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

async fn script(
    docker: &bollard::Docker,
    container_id: &str,
    script: &str,
    arguments: &[&str],
    within: Duration,
    stdin: Option<BoxStream<'static, Vec<u8>>>,
) -> Result<(), String> {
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
        Ran::Exited { exit_code: 0, .. } => Ok(()),
        Ran::Exited {
            exit_code, stderr, ..
        } => match stderr.text().0.trim() {
            "" => Err(format!("writing ended with exit code {exit_code}")),
            reason => Err(reason.to_string()),
        },
    }
}

pub async fn write(docker: &bollard::Docker, spec: &FileSpec, body: Body) -> Result<(), String> {
    let container = &spec.container_id;
    let path = if spec.path.starts_with('/') {
        spec.path.clone()
    } else {
        format!("./{}", spec.path)
    };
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
    .await;
    let (bytes, error) = {
        let mut received = received.lock().unwrap();
        (received.bytes.to_string(), received.error.take())
    };
    let written = match (filled, error) {
        (Ok(()), None) => {
            let arguments = [path.as_str(), &part, &bytes];
            script(docker, container, KEEP, &arguments, FINISH_WITHIN, None).await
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
