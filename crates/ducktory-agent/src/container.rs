use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bollard::container::LogOutput;
use bollard::exec::{CreateExecOptions, StartExecOptions, StartExecResults};
use futures_util::StreamExt;
use tokio::io::AsyncWriteExt;
use tokio::time::Instant;

const HEAD: usize = 64 * 1024;
const TAIL: usize = 64 * 1024;
const POLL: Duration = Duration::from_millis(100);
const AFTER_EXIT: Duration = Duration::from_millis(300);
const EXIT_CODE_WITHIN: Duration = Duration::from_secs(3);
const TAG_VARIABLE: &str = "DUCKTORY_EXEC";
static NEXT_TAG: AtomicU64 = AtomicU64::new(1);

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
                let _ = kill_tagged(&docker, &container, &tag).await;
            });
        }
    }
}

const KILL_SCRIPT: &str = "for p in /proc/[0-9]*; do pid=${p#/proc/}; [ \"$pid\" = \"$$\" ] && continue; if tr '\\0' '\\n' < \"$p/environ\" 2>/dev/null | grep -qx \"DUCKTORY_EXEC=$1\"; then kill -9 \"$pid\" 2>/dev/null; fi; done";

async fn kill_tagged(docker: &bollard::Docker, container: &str, tag: &str) -> Result<(), String> {
    let options = CreateExecOptions {
        attach_stdout: Some(true),
        attach_stderr: Some(true),
        cmd: Some(
            ["sh", "-c", KILL_SCRIPT, "sh", tag]
                .map(String::from)
                .to_vec(),
        ),
        ..Default::default()
    };
    let created = docker
        .create_exec(container, options)
        .await
        .map_err(|e| e.to_string())?;
    if let StartExecResults::Attached { mut output, .. } = docker
        .start_exec(&created.id, None)
        .await
        .map_err(|e| e.to_string())?
    {
        while output.next().await.is_some() {}
    }
    Ok(())
}

impl Container {
    pub fn connect(id: String) -> Result<Container, String> {
        let docker = bollard::Docker::connect_with_local_defaults().map_err(|e| e.to_string())?;
        Ok(Container { docker, id })
    }

    async fn exit_code(&self, exec_id: &str) -> Option<i64> {
        let until = Instant::now() + EXIT_CODE_WITHIN;
        loop {
            match self.docker.inspect_exec(exec_id).await {
                Ok(inspected) if inspected.running == Some(false) => return inspected.exit_code,
                Ok(_) if Instant::now() < until => tokio::time::sleep(POLL).await,
                _ => return None,
            }
        }
    }

    async fn running(&self, exec_id: &str) -> bool {
        match self.docker.inspect_exec(exec_id).await {
            Ok(inspected) => inspected.running != Some(false),
            Err(_) => true,
        }
    }

    async fn exec(
        &self,
        command: Vec<String>,
        stdin: Option<Vec<u8>>,
        within: Duration,
    ) -> Result<Output, String> {
        let tag = format!(
            "{}-{}",
            std::process::id(),
            NEXT_TAG.fetch_add(1, Ordering::Relaxed)
        );
        let options = CreateExecOptions {
            attach_stdin: Some(stdin.is_some()),
            attach_stdout: Some(true),
            attach_stderr: Some(true),
            tty: Some(false),
            working_dir: Some("/workspace".to_string()),
            env: Some(vec![format!("{TAG_VARIABLE}={tag}")]),
            cmd: Some(command),
            ..Default::default()
        };
        let created = self
            .docker
            .create_exec(&self.id, options)
            .await
            .map_err(|e| e.to_string())?;
        let start = StartExecOptions {
            detach: false,
            tty: false,
            output_capacity: None,
        };
        let StartExecResults::Attached {
            mut output,
            mut input,
        } = self
            .docker
            .start_exec(&created.id, Some(start))
            .await
            .map_err(|e| e.to_string())?
        else {
            return Err("Docker did not attach to the process".into());
        };
        let mut guard = KillOnDrop {
            docker: self.docker.clone(),
            container: self.id.clone(),
            tag: tag.clone(),
            armed: true,
        };
        let writer = tokio::spawn(async move {
            if let Some(bytes) = stdin {
                input.write_all(&bytes).await.map_err(|e| e.to_string())?;
            }
            input.shutdown().await.map_err(|e| e.to_string())
        });
        let deadline = Instant::now() + within;
        let mut stdout = Captured::default();
        let mut stderr = Captured::default();
        let mut timed_out = false;
        let mut ended_at: Option<Instant> = None;
        let mut tick = tokio::time::interval(POLL);
        loop {
            tokio::select! {
                frame = output.next() => match frame {
                    None => break,
                    Some(Ok(LogOutput::StdOut { message })) => stdout.push(&message),
                    Some(Ok(LogOutput::StdErr { message })) => stderr.push(&message),
                    Some(Ok(_)) => {}
                    Some(Err(e)) => return Err(e.to_string()),
                },
                _ = tick.tick() => {
                    if Instant::now() >= deadline {
                        timed_out = true;
                        break;
                    }
                    match ended_at {
                        Some(at) if at.elapsed() >= AFTER_EXIT => break,
                        Some(_) => {}
                        None => {
                            if !self.running(&created.id).await {
                                ended_at = Some(Instant::now());
                            }
                        }
                    }
                }
            }
        }
        if timed_out {
            let _ = kill_tagged(&self.docker, &self.id, &tag).await;
        }
        guard.armed = false;
        let exit_code = self.exit_code(&created.id).await;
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
        stdin: Option<Vec<u8>>,
        within: Duration,
    ) -> Result<Output, String> {
        self.exec(command, stdin, within).await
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
