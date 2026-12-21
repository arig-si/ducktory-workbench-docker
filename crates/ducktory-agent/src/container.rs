use std::time::Duration;

use async_trait::async_trait;
use bollard::container::LogOutput;
use bollard::exec::{CreateExecOptions, StartExecOptions, StartExecResults};
use futures_util::StreamExt;
use tokio::io::AsyncWriteExt;

const OUTPUT_LIMIT: usize = 256 * 1024;

#[derive(Debug, Default, Clone, PartialEq)]
pub struct Output {
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub truncated: bool,
    pub exit_code: Option<i64>,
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

impl Container {
    pub fn connect(id: String) -> Result<Container, String> {
        let docker = bollard::Docker::connect_with_local_defaults().map_err(|e| e.to_string())?;
        Ok(Container { docker, id })
    }

    async fn exec(&self, command: Vec<String>, stdin: Option<Vec<u8>>) -> Result<Output, String> {
        let options = CreateExecOptions {
            attach_stdin: Some(stdin.is_some()),
            attach_stdout: Some(true),
            attach_stderr: Some(true),
            tty: Some(false),
            working_dir: Some("/workspace".to_string()),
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
        let writer = async {
            if let Some(bytes) = stdin {
                input.write_all(&bytes).await.map_err(|e| e.to_string())?;
            }
            input.shutdown().await.map_err(|e| e.to_string())
        };
        let reader = async {
            let mut result = Output::default();
            while let Some(frame) = output.next().await {
                let (target, message) = match frame.map_err(|e| e.to_string())? {
                    LogOutput::StdOut { message } => (&mut result.stdout, message),
                    LogOutput::StdErr { message } => (&mut result.stderr, message),
                    _ => continue,
                };
                let room = OUTPUT_LIMIT.saturating_sub(target.len());
                if message.len() > room {
                    result.truncated = true;
                }
                target.extend_from_slice(&message[..message.len().min(room)]);
            }
            Ok::<_, String>(result)
        };
        let (written, read) = tokio::join!(writer, reader);
        let mut result = read?;
        written?;
        let inspected = self
            .docker
            .inspect_exec(&created.id)
            .await
            .map_err(|e| e.to_string())?;
        result.exit_code = inspected.exit_code;
        Ok(result)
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
        tokio::time::timeout(within, self.exec(command, stdin))
            .await
            .map_err(|_| {
                format!(
                    "the command did not end within {} seconds",
                    within.as_secs()
                )
            })?
    }
}
