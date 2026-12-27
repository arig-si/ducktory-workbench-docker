use std::{pin::Pin, time::Duration};

use async_trait::async_trait;
use bollard::container::LogOutput;
use bollard::exec::{CreateExecOptions, ResizeExecOptions, StartExecOptions, StartExecResults};
use futures_util::{Stream, StreamExt};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::time::{Instant, Interval};

pub const COLUMNS: u16 = 120;
pub const ROWS: u16 = 30;

const HEAD: usize = 64 * 1024;
const TAIL: usize = 64 * 1024;
const POLL: Duration = Duration::from_millis(100);
const AFTER_EXIT: Duration = Duration::from_millis(300);
const EXIT_CODE_WITHIN: Duration = Duration::from_secs(3);
const LONGEST_WAIT: Duration = Duration::from_secs(2);
const TAG_VARIABLE: &str = "DUCKTORY_EXEC";

#[derive(Debug, Default, Clone, PartialEq)]
pub struct Output {
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub exit_code: Option<i64>,
    pub timed_out: bool,
    pub write_error: Option<String>,
}

#[derive(Default)]
struct Captured {
    head: Vec<u8>,
    tail: Vec<u8>,
    cut: u64,
}

impl Captured {
    fn push(&mut self, bytes: &[u8]) {
        let room = HEAD.saturating_sub(self.head.len());
        let (to_head, rest) = bytes.split_at(room.min(bytes.len()));
        self.head.extend_from_slice(to_head);
        self.tail.extend_from_slice(rest);
        if self.tail.len() > TAIL {
            let excess = self.tail.len() - TAIL;
            self.tail.drain(..excess);
            self.cut += excess as u64;
        }
    }

    fn finish(self) -> Vec<u8> {
        let mut bytes = self.head;
        if self.cut > 0 {
            bytes.extend_from_slice(format!("\n[... {} bytes cut ...]\n", self.cut).as_bytes());
        }
        bytes.extend_from_slice(&self.tail);
        bytes
    }
}

#[async_trait]
pub trait Runner: Send + Sync {
    async fn run(
        &self,
        command: Vec<String>,
        cwd: String,
        stdin: Option<Vec<u8>>,
        within: Duration,
    ) -> Result<Output, String>;
}

pub struct Container {
    docker: bollard::Docker,
    id: String,
}

struct KillOnDrop {
    docker: bollard::Docker,
    container: String,
    tag: String,
    armed: bool,
}

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let (docker, container, tag) = (
            self.docker.clone(),
            self.container.clone(),
            self.tag.clone(),
        );
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let _ = signal_tagged(&docker, &container, &[&tag], Signal::Kill).await;
            });
        }
    }
}

#[derive(Clone, Copy)]
pub enum Signal {
    None,
    Term,
    Kill,
}

const NOT_STARTED: std::ops::RangeInclusive<i64> = 126..=127;
const SIGNAL_SCRIPT: &str = "signal=$1; shift; tags=$(printf 'DUCKTORY_EXEC=%s\\n' \"$@\"); found=0; for p in /proc/[0-9]*; do pid=${p#/proc/}; [ \"$pid\" = \"$$\" ] && continue; if tr '\\0' '\\n' < \"$p/environ\" 2>/dev/null | grep -qxF \"$tags\"; then kill -\"$signal\" \"$pid\" 2>/dev/null && found=$((found + 1)); fi; done; echo \"$found\"";

async fn signal_tagged(
    docker: &bollard::Docker,
    container: &str,
    tags: &[&str],
    signal: Signal,
) -> Result<usize, String> {
    let signal = match signal {
        Signal::None => "0",
        Signal::Term => "TERM",
        Signal::Kill => "KILL",
    };
    let options = CreateExecOptions {
        attach_stdout: Some(true),
        attach_stderr: Some(true),
        cmd: Some(
            ["sh", "-c", SIGNAL_SCRIPT, "sh", signal]
                .iter()
                .chain(tags)
                .map(|part| part.to_string())
                .collect(),
        ),
        ..Default::default()
    };
    let created = docker
        .create_exec(container, options)
        .await
        .map_err(|e| e.to_string())?;
    let (mut found, mut errors) = (String::new(), String::new());
    if let StartExecResults::Attached { mut output, .. } = docker
        .start_exec(&created.id, None)
        .await
        .map_err(|e| e.to_string())?
    {
        while let Some(Ok(frame)) = output.next().await {
            match frame {
                LogOutput::StdOut { .. } => found.push_str(&frame.to_string()),
                _ => errors.push_str(&frame.to_string()),
            }
        }
    }
    found
        .trim()
        .parse()
        .map_err(|_| format!("The processes cannot be signalled: {}", errors.trim()))
}

pub struct Exec {
    pub command: Vec<String>,
    pub cwd: String,
    pub tag: String,
    pub input: bool,
    pub pty: bool,
    pub poll: Duration,
}

pub type Input = Pin<Box<dyn AsyncWrite + Send>>;

pub struct Attached {
    docker: bollard::Docker,
    exec_id: String,
    output: Pin<Box<dyn Stream<Item = Result<LogOutput, bollard::errors::Error>> + Send>>,
    tick: Interval,
    ended_at: Option<Instant>,
}

impl Attached {
    pub async fn next(&mut self) -> Option<Result<LogOutput, String>> {
        loop {
            tokio::select! {
                frame = self.output.next() => return frame.map(|f| f.map_err(|e| e.to_string())),
                _ = self.tick.tick() => match self.ended_at {
                    Some(at) if at.elapsed() >= AFTER_EXIT => return None,
                    Some(_) => {}
                    None => {
                        if self.exited().await.is_some() {
                            self.ended_at = Some(Instant::now());
                            self.tick = tokio::time::interval(POLL);
                        }
                    }
                }
            }
        }
    }

    async fn exited(&mut self) -> Option<Option<i64>> {
        match self.docker.inspect_exec(&self.exec_id).await {
            Ok(inspected) => (inspected.running == Some(false)).then_some(inspected.exit_code),
            Err(bollard::errors::Error::DockerResponseServerError {
                status_code: 404 | 409,
                ..
            }) => Some(None),
            Err(_) => None,
        }
    }

    pub async fn exit_code(&mut self) -> Option<i64> {
        let mut wait = POLL;
        loop {
            if let Some(code) = self.exited().await {
                return code;
            }
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(LONGEST_WAIT);
        }
    }
}

pub fn new_tag() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

impl Container {
    pub fn connect(id: String) -> Result<Container, String> {
        let docker = bollard::Docker::connect_with_local_defaults().map_err(|e| e.to_string())?;
        Ok(Container { docker, id })
    }

    pub async fn signal(&self, tags: &[&str], signal: Signal) -> Result<usize, String> {
        signal_tagged(&self.docker, &self.id, tags, signal).await
    }

    pub async fn attach(&self, exec: Exec) -> Result<(Attached, Input), String> {
        let options = CreateExecOptions {
            attach_stdin: Some(exec.input),
            attach_stdout: Some(true),
            attach_stderr: Some(true),
            tty: Some(exec.pty),
            working_dir: Some(exec.cwd),
            env: Some(vec![format!("{TAG_VARIABLE}={}", exec.tag)]),
            cmd: Some(exec.command),
            ..Default::default()
        };
        let exec_id = self
            .docker
            .create_exec(&self.id, options)
            .await
            .map_err(|e| e.to_string())?
            .id;
        let start = StartExecOptions {
            detach: false,
            tty: exec.pty,
            output_capacity: None,
        };
        let StartExecResults::Attached { output, input } = self
            .docker
            .start_exec(&exec_id, Some(start))
            .await
            .map_err(|e| e.to_string())?
        else {
            return Err("Docker did not attach to the process".into());
        };
        if exec.pty {
            let size = ResizeExecOptions {
                height: ROWS,
                width: COLUMNS,
            };
            let _ = self.docker.resize_exec(&exec_id, size).await;
        }
        let attached = Attached {
            docker: self.docker.clone(),
            exec_id,
            output,
            tick: tokio::time::interval(exec.poll),
            ended_at: None,
        };
        Ok((attached, input))
    }

    pub async fn file(&self, path: &str, cwd: String) -> Result<Vec<u8>, String> {
        let exec = Exec {
            command: ["cat", "--", path].map(String::from).to_vec(),
            cwd,
            tag: new_tag(),
            input: false,
            pty: false,
            poll: POLL,
        };
        let _guard = self.kill_on_drop(&exec.tag);
        let (mut attached, _input) = self.attach(exec).await?;
        let (mut bytes, mut error) = (Vec::new(), Vec::new());
        while let Some(frame) = attached.next().await {
            match frame? {
                LogOutput::StdOut { message } => bytes.extend_from_slice(&message),
                other => error.extend_from_slice(&other.into_bytes()),
            }
        }
        match attached.exit_code().await {
            Some(0) => Ok(bytes),
            Some(code) if NOT_STARTED.contains(&code) => {
                Err(String::from_utf8_lossy(&bytes).trim_end().to_string())
            }
            _ => Err(String::from_utf8_lossy(&error).trim_end().to_string()),
        }
    }

    fn kill_on_drop(&self, tag: &str) -> KillOnDrop {
        KillOnDrop {
            docker: self.docker.clone(),
            container: self.id.clone(),
            tag: tag.to_string(),
            armed: true,
        }
    }

    async fn exec(
        &self,
        command: Vec<String>,
        cwd: String,
        stdin: Option<Vec<u8>>,
        within: Duration,
    ) -> Result<Output, String> {
        let tag = new_tag();
        let exec = Exec {
            command,
            cwd,
            tag: tag.clone(),
            input: stdin.is_some(),
            pty: false,
            poll: POLL,
        };
        let (mut attached, mut input) = self.attach(exec).await?;
        let mut guard = self.kill_on_drop(&tag);
        let writer = tokio::spawn(async move {
            if let Some(bytes) = stdin {
                input.write_all(&bytes).await.map_err(|e| e.to_string())?;
            }
            input.shutdown().await.map_err(|e| e.to_string())
        });
        let deadline = Instant::now() + within;
        let mut stdout = Captured::default();
        let mut stderr = Captured::default();
        let timed_out = loop {
            match tokio::time::timeout_at(deadline, attached.next()).await {
                Err(_) => break true,
                Ok(None) => break false,
                Ok(Some(Err(e))) => return Err(e),
                Ok(Some(Ok(LogOutput::StdOut { message }))) => stdout.push(&message),
                Ok(Some(Ok(LogOutput::StdErr { message }))) => stderr.push(&message),
                Ok(Some(Ok(_))) => {}
            }
        };
        if timed_out {
            let _ = self.signal(&[&tag], Signal::Kill).await;
        }
        guard.armed = false;
        let exit_code = tokio::time::timeout(EXIT_CODE_WITHIN, attached.exit_code())
            .await
            .unwrap_or(None);
        let write_error = match tokio::time::timeout(POLL, writer).await {
            Ok(Ok(Err(e))) => Some(e),
            _ => None,
        };
        Ok(Output {
            stdout: stdout.finish(),
            stderr: stderr.finish(),
            exit_code,
            timed_out,
            write_error,
        })
    }
}

#[async_trait]
impl Runner for Container {
    async fn run(
        &self,
        command: Vec<String>,
        cwd: String,
        stdin: Option<Vec<u8>>,
        within: Duration,
    ) -> Result<Output, String> {
        self.exec(command, cwd, stdin, within).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_output_keeps_its_head_and_its_tail() {
        let mut captured = Captured::default();
        let all: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
        for chunk in all.chunks(7_000) {
            captured.push(chunk);
        }
        let kept = captured.finish();
        assert!(kept.starts_with(&all[..HEAD]));
        assert!(kept.ends_with(&all[all.len() - TAIL..]));
        let cut = all.len() - HEAD - TAIL;
        let marker = format!("[... {cut} bytes cut ...]");
        assert!(String::from_utf8_lossy(&kept).contains(&marker));
        assert!(kept.len() < HEAD + TAIL + 100);
    }

    #[test]
    fn a_short_output_is_kept_whole() {
        let mut captured = Captured::default();
        captured.push(b"abc");
        captured.push(b"def");
        assert_eq!(captured.finish(), b"abcdef");
    }
}
