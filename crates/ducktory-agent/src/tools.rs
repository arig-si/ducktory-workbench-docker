use std::sync::Arc;
use std::time::Duration;

use strands::{CancelSignal, ToolContext, ToolError, tools};

use crate::{
    container::{Output, Runner},
    tasks::{Command, Tasks},
};

const SECONDS: u64 = 120;
const DEFAULT_LENGTH: u64 = 128 * 1024;
const MAX_LENGTH: u64 = 512 * 1024;
pub const RESERVED: [&str; 8] = [
    "shell",
    "write_stdin",
    "task_stop",
    "task_list",
    "read",
    "write",
    "retrieve_context",
    "todo_write",
];

pub struct Workbench {
    pub container: Arc<dyn Runner>,
    pub tasks: Arc<Tasks>,
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn failure(output: &Output) -> ToolError {
    let mut parts = Vec::new();
    if output.timed_out {
        parts.push(format!(
            "It was still not done after {SECONDS} seconds and was ended."
        ));
    }
    if !output.stdout.is_empty() {
        parts.push(text(&output.stdout));
    }
    if !output.stderr.is_empty() {
        parts.push(format!("stderr:\n{}", text(&output.stderr)));
    }
    if let Some(code) = output.exit_code {
        parts.push(format!("exit code {code}"));
    }
    ToolError::msg(parts.join("\n"))
}

impl Workbench {
    async fn run(
        &self,
        cancel: &CancelSignal,
        command: &[&str],
        stdin: Option<Vec<u8>>,
    ) -> Result<Output, ToolError> {
        let command = command.iter().map(|s| s.to_string()).collect();
        let cwd = self.tasks.cwd().map_err(ToolError::msg)?;
        let running = self
            .container
            .run(command, cwd, stdin, Duration::from_secs(SECONDS));
        tokio::select! {
            output = running => output.map_err(ToolError::msg),
            _ = cancel.cancelled() => Err(ToolError::msg("cancelled; the command was killed")),
        }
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
            )
            .await?;
        if output.exit_code != Some(0) {
            return Err(failure(&output));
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
            )
            .await?;
        if output.exit_code != Some(0) {
            return Err(failure(&output));
        }
        if let Some(error) = &output.write_error {
            return Err(ToolError::msg(format!("Writing failed: {error}")));
        }
        Ok(format!("Wrote {} bytes to {path}", content.len()))
    }
}

#[tools]
impl Workbench {
    /// Run a shell command with sh -c in the Workbench. Returns what it wrote and its exit code. cwd is the directory it runs in (default: the session's directory). Every command is a task with an output file. With bg: true the answer comes at once, with the task's id and the path of its output file. A command still running after timeout_sec (default 120), or when a message arrives for you, is not killed: it goes on in the background and the answer has what it wrote so far. When a background task ends you are told with <background-task id exit-code output/>, so do not wait or poll for it; do other work, or end your turn. pty: true runs the command on a terminal of 120 columns by 30 rows, for programs that need one; its output file holds the text as the screen shows it. To write to a program with write_stdin, start it with bg: true, and pty: true if it needs a terminal. With pty alone you can write only once the command has moved to the background; a command with neither has an empty input.
    #[tool]
    pub async fn shell(
        &self,
        #[tool(context)] ctx: &ToolContext,
        cmd: String,
        cwd: Option<String>,
        timeout_sec: Option<u64>,
        bg: Option<bool>,
        pty: Option<bool>,
    ) -> Result<String, ToolError> {
        let bg = bg.unwrap_or(false);
        let command = Command {
            cmd,
            cwd,
            timeout_sec,
            bg,
            pty: pty.unwrap_or(false),
        };
        let answer = if bg {
            self.tasks.run_in_background(command).await
        } else {
            self.tasks.run(ctx.cancel_signal(), command).await
        };
        answer.map_err(ToolError::msg)
    }

    /// Write to the input of a running task that was started with bg or pty. Give exactly one of data, the text to write, and data_file, the path of a file in the Workbench whose bytes are written, for a secret or a long input; a relative path starts in the session's directory. close: true closes the program's input after the write, for a program that reads to the end of its input; with data "" it only closes. A closed input cannot be written to again. Nothing is added: end a line with \n, or press Enter on a terminal with \r. On a terminal, keys are their characters, such as \u0003 for Ctrl-C and \u001b[A for the up arrow; its input cannot be closed, so write \u0004 (Ctrl-D) at the start of a line instead of close. What the program answers is in the task's output file.
    #[tool]
    pub async fn write_stdin(
        &self,
        #[tool(context)] ctx: &ToolContext,
        task_id: String,
        data: Option<String>,
        data_file: Option<String>,
        close: Option<bool>,
    ) -> Result<String, ToolError> {
        self.tasks
            .write_stdin(
                ctx.cancel_signal(),
                &task_id,
                data,
                data_file,
                close.unwrap_or(false),
            )
            .await
            .map_err(ToolError::msg)
    }

    /// Ask a task to end, with every process it started, and say whether it did. force: true kills them. It also ends the processes that a command which has already ended left behind.
    #[tool]
    pub async fn task_stop(
        &self,
        #[tool(context)] ctx: &ToolContext,
        task_id: String,
        force: Option<bool>,
    ) -> Result<String, ToolError> {
        self.tasks
            .stop(ctx.cancel_signal(), &task_id, force.unwrap_or(false))
            .await
            .map_err(ToolError::msg)
    }

    /// List the tasks, newest first, with their id, state, exit code, output file and command.
    #[tool]
    pub async fn task_list(&self) -> Result<String, ToolError> {
        Ok(self.tasks.list())
    }

    /// Read a file of the Workbench as UTF-8 text, from byte offset (default 0) for at most length bytes (default 131072, at most 524288). A relative path starts in the session's directory. When the file has more, the answer says so and where to continue.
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

    /// Write a file of the Workbench from UTF-8 text, replacing it and making missing directories. A relative path starts in the session's directory.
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
    use crate::container::Container;
    use async_trait::async_trait;
    use std::sync::Mutex;
    use strands::CancelHandle;

    type Call = (Vec<String>, String, Option<Vec<u8>>);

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
            cwd: String,
            stdin: Option<Vec<u8>>,
            _: Duration,
        ) -> Result<Output, String> {
            self.calls.lock().unwrap().push((command, cwd, stdin));
            Ok(self.answer.lock().unwrap().clone())
        }
    }

    fn tasks() -> Arc<Tasks> {
        let tasks = Tasks::new(Arc::new(Container::connect("none".into()).unwrap()));
        tasks.open("/home/me".into(), Box::new(|_| ()));
        tasks
    }

    fn bench(answer: Output) -> (Workbench, Arc<Fake>) {
        let fake = Arc::new(Fake {
            answer: Mutex::new(answer),
            ..Default::default()
        });
        (
            Workbench {
                container: fake.clone(),
                tasks: tasks(),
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
            assert_eq!(calls[0].1, "/home/me");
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
        assert_eq!(calls[0].1, "/home/me");
        assert_eq!(calls[0].2.as_deref(), Some(content.as_bytes()));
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
            _: String,
            _: Option<Vec<u8>>,
            _: Duration,
        ) -> Result<Output, String> {
            std::future::pending().await
        }
    }

    #[tokio::test]
    async fn a_cancelled_read_ends_at_once() {
        let bench = Workbench {
            container: Arc::new(Hangs),
            tasks: tasks(),
        };
        let handle = CancelHandle::new();
        let signal = handle.signal();
        let running =
            tokio::spawn(async move { bench.read_in(&signal, "f".into(), None, None).await });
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
