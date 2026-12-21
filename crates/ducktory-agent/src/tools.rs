use std::sync::Arc;
use std::time::Duration;

use strands::{CancelSignal, ToolContext, ToolError, tools};

use crate::container::{Output, Runner};

const DEFAULT_SECONDS: u64 = 600;
const MAX_SECONDS: u64 = 3600;
const READ_SECONDS: u64 = 120;
const DEFAULT_LENGTH: u64 = 128 * 1024;
const MAX_LENGTH: u64 = 512 * 1024;
pub const RESERVED: [&str; 5] = ["shell", "read", "write", "retrieve_context", "todo_write"];

pub struct Workbench {
    pub container: Arc<dyn Runner>,
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn describe(output: &Output, seconds: u64) -> String {
    let mut parts = Vec::new();
    if output.timed_out {
        parts.push(format!(
            "The command was still running after {seconds} seconds and was killed. What it wrote until then:"
        ));
    }
    if !output.stdout.is_empty() {
        parts.push(text(&output.stdout));
    }
    if !output.stderr.is_empty() {
        parts.push(format!("stderr:\n{}", text(&output.stderr)));
    }
    if !output.timed_out {
        match output.exit_code {
            Some(0) => {}
            Some(code) => parts.push(format!("exit code {code}")),
            None => parts.push("The exit code could not be read.".to_string()),
        }
    }
    parts.join("\n")
}

impl Workbench {
    async fn run(
        &self,
        cancel: &CancelSignal,
        command: &[&str],
        stdin: Option<Vec<u8>>,
        seconds: u64,
    ) -> Result<Output, ToolError> {
        let command = command.iter().map(|s| s.to_string()).collect();
        let running = self
            .container
            .run(command, stdin, Duration::from_secs(seconds));
        tokio::select! {
            output = running => output.map_err(ToolError::msg),
            _ = cancel.cancelled() => Err(ToolError::msg("cancelled; the command was killed")),
        }
    }
}

impl Workbench {
    async fn shell_in(
        &self,
        cancel: &CancelSignal,
        command: String,
        timeout_seconds: Option<u64>,
    ) -> Result<String, ToolError> {
        let seconds = timeout_seconds
            .unwrap_or(DEFAULT_SECONDS)
            .clamp(1, MAX_SECONDS);
        let output = self
            .run(cancel, &["sh", "-c", &command], None, seconds)
            .await?;
        let described = describe(&output, seconds);
        Ok(if described.is_empty() {
            "(no output)".to_string()
        } else {
            described
        })
    }

    async fn read_in(
        &self,
        cancel: &CancelSignal,
        path: String,
        offset: Option<u64>,
        length: Option<u64>,
    ) -> Result<String, ToolError> {
        let offset = offset.unwrap_or(0);
        let length = length.unwrap_or(DEFAULT_LENGTH).clamp(1, MAX_LENGTH);
        let script = "size=$(wc -c < \"$1\") || exit 1; echo \"$size\"; tail -c +$(( $2 + 1 )) -- \"$1\" | head -c \"$3\"";
        let output = self
            .run(
                cancel,
                &[
                    "sh",
                    "-c",
                    script,
                    "sh",
                    &path,
                    &offset.to_string(),
                    &length.to_string(),
                ],
                None,
                READ_SECONDS,
            )
            .await?;
        if output.exit_code != Some(0) {
            return Err(ToolError::msg(describe(&output, READ_SECONDS)));
        }
        let split = output
            .stdout
            .iter()
            .position(|b| *b == b'\n')
            .ok_or_else(|| ToolError::msg("unexpected answer while reading"))?;
        let size: u64 = text(&output.stdout[..split])
            .trim()
            .parse()
            .map_err(|_| ToolError::msg("unexpected answer while reading"))?;
        let body = &output.stdout[split + 1..];
        let mut content = text(body);
        let end = offset + body.len() as u64;
        if end < size {
            content.push_str(&format!(
                "\n[showing bytes {offset} to {end} of {size}; continue with offset {end}]"
            ));
        }
        Ok(content)
    }

    async fn write_in(
        &self,
        cancel: &CancelSignal,
        path: String,
        content: String,
    ) -> Result<String, ToolError> {
        let script = "mkdir -p -- \"$(dirname -- \"$1\")\" && cat > \"$1\"";
        let output = self
            .run(
                cancel,
                &["sh", "-c", script, "sh", &path],
                Some(content.clone().into_bytes()),
                READ_SECONDS,
            )
            .await?;
        if output.exit_code != Some(0) {
            return Err(ToolError::msg(describe(&output, READ_SECONDS)));
        }
        if let Some(error) = &output.write_error {
            return Err(ToolError::msg(format!("Writing failed: {error}")));
        }
        Ok(format!("Wrote {} bytes to {path}", content.len()))
    }
}

#[tools]
impl Workbench {
    /// Run a shell command with sh -c in /workspace of the Workbench. Returns what it wrote and its exit code. The answer returns when the command itself ends, even if it left a process in the background. A command that runs longer than timeout_seconds (default 600, at most 3600) is killed.
    #[tool]
    pub async fn shell(
        &self,
        #[tool(context)] ctx: &ToolContext,
        command: String,
        timeout_seconds: Option<u64>,
    ) -> Result<String, ToolError> {
        self.shell_in(ctx.cancel_signal(), command, timeout_seconds)
            .await
    }

    /// Read a file of the Workbench as UTF-8 text, from byte offset (default 0) for at most length bytes (default 131072, at most 524288). A relative path starts in /workspace. When the file has more, the answer says so and where to continue.
    #[tool]
    pub async fn read(
        &self,
        #[tool(context)] ctx: &ToolContext,
        path: String,
        offset: Option<u64>,
        length: Option<u64>,
    ) -> Result<String, ToolError> {
        self.read_in(ctx.cancel_signal(), path, offset, length)
            .await
    }

    /// Write a file of the Workbench from UTF-8 text, replacing it and making missing directories. A relative path starts in /workspace.
    #[tool]
    pub async fn write(
        &self,
        #[tool(context)] ctx: &ToolContext,
        path: String,
        content: String,
    ) -> Result<String, ToolError> {
        self.write_in(ctx.cancel_signal(), path, content).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use std::sync::Mutex;
    use strands::CancelHandle;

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
            exit_code: Some(code),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn a_command_runs_with_sh_and_reports_output_and_failure() {
        let (bench, fake) = bench(done("out\n", "warn\n", 2));
        let answer = bench
            .shell_in(&CancelHandle::new().signal(), "ls".into(), Some(99_999))
            .await
            .unwrap();
        assert_eq!(answer, "out\n\nstderr:\nwarn\n\nexit code 2");
        {
            let calls = fake.calls.lock().unwrap();
            assert_eq!(calls[0].0, ["sh", "-c", "ls"]);
            assert_eq!(calls[0].2, Duration::from_secs(MAX_SECONDS));
        }
        *fake.answer.lock().unwrap() = done("", "", 0);
        assert_eq!(
            bench
                .shell_in(&CancelHandle::new().signal(), "true".into(), None)
                .await
                .unwrap(),
            "(no output)"
        );
        assert_eq!(
            fake.calls.lock().unwrap()[1].2,
            Duration::from_secs(DEFAULT_SECONDS)
        );
    }

    #[tokio::test]
    async fn a_command_that_timed_out_says_so_and_keeps_its_output() {
        let (bench, _) = bench(Output {
            stdout: "partial\n".into(),
            timed_out: true,
            ..Default::default()
        });
        let answer = bench
            .shell_in(&CancelHandle::new().signal(), "sleep 99".into(), Some(5))
            .await
            .unwrap();
        assert!(answer.contains("still running after 5 seconds and was killed"));
        assert!(answer.contains("partial"));
        assert!(!answer.contains("exit code"));
    }

    #[tokio::test]
    async fn a_file_is_read_in_a_window_and_the_answer_says_where_to_continue() {
        let (bench, fake) = bench(done("1000\nhello", "", 0));
        let answer = bench
            .read_in(
                &CancelHandle::new().signal(),
                "a/b.txt".into(),
                Some(10),
                Some(5),
            )
            .await
            .unwrap();
        assert!(answer.starts_with("hello\n[showing bytes 10 to 15 of 1000"));
        assert!(answer.contains("continue with offset 15"));
        {
            let calls = fake.calls.lock().unwrap();
            assert_eq!(calls[0].0[3..], ["sh", "a/b.txt", "10", "5"]);
        }
        *fake.answer.lock().unwrap() = done("5\nhello", "", 0);
        assert_eq!(
            bench
                .read_in(&CancelHandle::new().signal(), "f".into(), None, None)
                .await
                .unwrap(),
            "hello"
        );
        *fake.answer.lock().unwrap() = done("", "wc: nope: No such file or directory\n", 1);
        let error = bench
            .read_in(&CancelHandle::new().signal(), "nope".into(), None, None)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("No such file"));
    }

    #[tokio::test]
    async fn a_file_is_written_through_stdin_so_its_size_and_content_do_not_matter() {
        let (bench, fake) = bench(done("", "", 0));
        let content = "it's \"quoted\" $(not run)\n".repeat(10_000);
        let answer = bench
            .write_in(
                &CancelHandle::new().signal(),
                "dir/f.txt".into(),
                content.clone(),
            )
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

    #[tokio::test]
    async fn a_write_that_the_shell_refused_reports_its_error_not_the_broken_pipe() {
        let (bench, _) = bench(Output {
            stderr: "sh: can't create /ro/f: Read-only file system\n".into(),
            exit_code: Some(1),
            write_error: Some("Broken pipe".into()),
            ..Default::default()
        });
        let error = bench
            .write_in(&CancelHandle::new().signal(), "/ro/f".into(), "x".into())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("Read-only"));
        assert!(!error.to_string().contains("Broken pipe"));
    }

    struct Hangs;

    #[async_trait]
    impl Runner for Hangs {
        async fn run(
            &self,
            _: Vec<String>,
            _: Option<Vec<u8>>,
            _: Duration,
        ) -> Result<Output, String> {
            std::future::pending().await
        }
    }

    #[tokio::test]
    async fn a_cancelled_command_ends_at_once() {
        let bench = Workbench {
            container: Arc::new(Hangs),
        };
        let handle = CancelHandle::new();
        let signal = handle.signal();
        let running =
            tokio::spawn(async move { bench.shell_in(&signal, "sleep 99".into(), None).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        handle.cancel(strands::CancelOptions::default());
        let error = tokio::time::timeout(Duration::from_secs(2), running)
            .await
            .expect("the tool ends")
            .unwrap()
            .unwrap_err();
        assert!(error.to_string().contains("cancelled"), "{error}");
    }
}
