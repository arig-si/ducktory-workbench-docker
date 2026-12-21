use std::sync::Arc;
use std::time::Duration;

use strands::{ToolError, tools};

use crate::container::{Output, Runner};

const DEFAULT_SECONDS: u64 = 600;
const MAX_SECONDS: u64 = 3600;

pub struct Workbench {
    pub container: Arc<dyn Runner>,
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn describe(output: &Output) -> String {
    let mut parts = Vec::new();
    if !output.stdout.is_empty() {
        parts.push(text(&output.stdout));
    }
    if !output.stderr.is_empty() {
        parts.push(format!("stderr:\n{}", text(&output.stderr)));
    }
    if output.truncated {
        parts.push("(the output was cut)".to_string());
    }
    match output.exit_code {
        Some(0) => {}
        Some(code) => parts.push(format!("exit code {code}")),
        None => parts.push("exit code unknown".to_string()),
    }
    parts.join("\n")
}

impl Workbench {
    async fn run(
        &self,
        command: &[&str],
        stdin: Option<Vec<u8>>,
        seconds: u64,
    ) -> Result<Output, ToolError> {
        let command = command.iter().map(|s| s.to_string()).collect();
        self.container
            .run(command, stdin, Duration::from_secs(seconds))
            .await
            .map_err(ToolError::msg)
    }
}

#[tools]
impl Workbench {
    /// Run a shell command with sh -c in /workspace of the Workbench. Returns what it wrote and its exit code. A command that runs longer than timeout_seconds (default 600, at most 3600) is abandoned.
    #[tool]
    pub async fn shell(
        &self,
        command: String,
        timeout_seconds: Option<u64>,
    ) -> Result<String, ToolError> {
        let seconds = timeout_seconds
            .unwrap_or(DEFAULT_SECONDS)
            .clamp(1, MAX_SECONDS);
        let output = self.run(&["sh", "-c", &command], None, seconds).await?;
        let described = describe(&output);
        Ok(if described.is_empty() {
            "(no output)".to_string()
        } else {
            described
        })
    }

    /// Read a file of the Workbench as UTF-8 text. A relative path starts in /workspace.
    #[tool]
    pub async fn read(&self, path: String) -> Result<String, ToolError> {
        let output = self
            .run(&["cat", "--", &path], None, DEFAULT_SECONDS)
            .await?;
        if output.exit_code != Some(0) {
            return Err(ToolError::msg(describe(&output)));
        }
        let mut content = text(&output.stdout);
        if output.truncated {
            content.push_str("\n(the file was cut)");
        }
        Ok(content)
    }

    /// Write a file of the Workbench from UTF-8 text, replacing it and making missing directories. A relative path starts in /workspace.
    #[tool]
    pub async fn write(&self, path: String, content: String) -> Result<String, ToolError> {
        let script = "mkdir -p -- \"$(dirname -- \"$1\")\" && cat > \"$1\"";
        let output = self
            .run(
                &["sh", "-c", script, "sh", &path],
                Some(content.clone().into_bytes()),
                DEFAULT_SECONDS,
            )
            .await?;
        if output.exit_code != Some(0) {
            return Err(ToolError::msg(describe(&output)));
        }
        Ok(format!("Wrote {} bytes to {path}", content.len()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use std::sync::Mutex;

    type Call = (Vec<String>, Option<Vec<u8>>, Duration);

    #[derive(Default)]
    struct Fake {
        calls: Mutex<Vec<Call>>,
        answer: Mutex<Output>,
    }

    #[async_trait]
    impl Runner for Fake {
        async fn run(
            &self,
            command: Vec<String>,
            stdin: Option<Vec<u8>>,
            within: Duration,
        ) -> Result<Output, String> {
            self.calls.lock().unwrap().push((command, stdin, within));
            Ok(self.answer.lock().unwrap().clone())
        }
    }

    fn bench(answer: Output) -> (Workbench, Arc<Fake>) {
        let fake = Arc::new(Fake {
            answer: Mutex::new(answer),
            ..Default::default()
        });
        (
            Workbench {
                container: fake.clone(),
            },
            fake,
        )
    }

    fn done(stdout: &str, stderr: &str, code: i64) -> Output {
        Output {
            stdout: stdout.into(),
            stderr: stderr.into(),
            truncated: false,
            exit_code: Some(code),
        }
    }

    #[tokio::test]
    async fn a_command_runs_with_sh_and_reports_output_and_failure() {
        let (bench, fake) = bench(done("out\n", "warn\n", 2));
        let answer = bench.shell("ls".into(), Some(99_999)).await.unwrap();
        assert_eq!(answer, "out\n\nstderr:\nwarn\n\nexit code 2");
        {
            let calls = fake.calls.lock().unwrap();
            assert_eq!(calls[0].0, ["sh", "-c", "ls"]);
            assert_eq!(calls[0].2, Duration::from_secs(MAX_SECONDS));
        }
        *fake.answer.lock().unwrap() = done("", "", 0);
        assert_eq!(
            bench.shell("true".into(), None).await.unwrap(),
            "(no output)"
        );
        assert_eq!(
            fake.calls.lock().unwrap()[1].2,
            Duration::from_secs(DEFAULT_SECONDS)
        );
    }

    #[tokio::test]
    async fn a_file_is_read_and_a_failed_read_is_an_error() {
        let (bench, fake) = bench(done("hello", "", 0));
        assert_eq!(bench.read("a/b.txt".into()).await.unwrap(), "hello");
        assert_eq!(fake.calls.lock().unwrap()[0].0, ["cat", "--", "a/b.txt"]);
        *fake.answer.lock().unwrap() = done("", "cat: nope: No such file or directory\n", 1);
        let error = bench.read("nope".into()).await.unwrap_err();
        assert!(error.to_string().contains("No such file"));
    }

    #[tokio::test]
    async fn a_file_is_written_through_stdin_so_its_size_and_content_do_not_matter() {
        let (bench, fake) = bench(done("", "", 0));
        let content = "it's \"quoted\" $(not run)\n".repeat(10_000);
        let answer = bench
            .write("dir/f.txt".into(), content.clone())
            .await
            .unwrap();
        assert_eq!(
            answer,
            format!("Wrote {} bytes to dir/f.txt", content.len())
        );
        let calls = fake.calls.lock().unwrap();
        assert_eq!(calls[0].0[3..], ["sh", "dir/f.txt"]);
        assert_eq!(calls[0].1.as_deref(), Some(content.as_bytes()));
        assert!(!calls[0].0[2].contains("f.txt"));
    }
}
