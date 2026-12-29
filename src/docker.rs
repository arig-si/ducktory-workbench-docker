use std::collections::{BTreeMap, HashMap};

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use async_trait::async_trait;
use bollard::container::LogOutput;
use bollard::errors::Error as BollardError;
use bollard::exec::{CreateExecOptions, StartExecOptions, StartExecResults};
use bollard::models::{ContainerCreateBody, HostConfig, RestartPolicy, RestartPolicyNameEnum};
use bollard::query_parameters::{
    CreateContainerOptions, CreateImageOptionsBuilder, InspectImageOptions,
    ListContainersOptionsBuilder, RemoveContainerOptionsBuilder, RestartContainerOptions,
};
use futures_util::StreamExt;
use futures_util::stream::BoxStream;
use tokio::io::AsyncWrite;

use crate::command::{self, Tail};
use crate::file::{self, Body};

pub const PROVIDER_LABEL: &str = "si.arig.ducktory.workbench-provider";
pub const WORKBENCH_LABEL: &str = "si.arig.ducktory.workbench-id";
pub const OFFER_LABEL: &str = "si.arig.ducktory.offer";

#[derive(Debug, Clone, PartialEq)]
pub struct ContainerSpec {
    pub image: String,
    pub labels: BTreeMap<String, String>,
    pub network: Option<String>,
    pub env: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Found {
    pub workbench_id: String,
    pub offer: String,
    pub container_id: String,
    pub running: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExecSpec {
    pub container_id: String,
    pub command: Vec<String>,
    pub env: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunSpec {
    pub container_id: String,
    pub command: Vec<String>,
    pub stdin: Option<Vec<u8>>,
    pub env: Vec<String>,
    pub within: Duration,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FileSpec {
    pub container_id: String,
    pub path: String,
    pub within: Duration,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Ran {
    Exited {
        exit_code: i64,
        stdout: Tail,
        stderr: Tail,
        unread: bool,
    },
    TimedOut,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Exit {
    Gone(Option<i64>),
    Running,
}

pub struct Process {
    pub stdin: Pin<Box<dyn AsyncWrite + Send>>,
    pub stdout: BoxStream<'static, Result<Vec<u8>, String>>,
    pub exit: Pin<Box<dyn Future<Output = Exit> + Send>>,
    pub stop: Option<tokio::sync::oneshot::Sender<tokio::sync::oneshot::Sender<()>>>,
}

#[async_trait]
pub trait Docker: Send + Sync {
    async fn create(&self, spec: &ContainerSpec) -> Result<String, String>;
    async fn list(&self, provider: &str) -> Result<Vec<Found>, String>;
    async fn remove(&self, container_id: &str) -> Result<(), String>;
    async fn restart(&self, container_id: &str) -> Result<(), String>;
    async fn exec(&self, spec: &ExecSpec) -> Result<Process, String>;
    async fn run(&self, spec: &RunSpec) -> Result<Ran, String>;
    async fn write_file(&self, spec: &FileSpec, body: Body) -> Result<(), String>;
    async fn read_file(&self, spec: &FileSpec) -> Result<(u64, Body), String>;
}

const MAX_FRAME: usize = 16 << 20;

pub struct Engine {
    docker: bollard::Docker,
}

impl Engine {
    pub fn connect() -> Result<Engine, String> {
        let docker = bollard::Docker::connect_with_local_defaults().map_err(|e| e.to_string())?;
        Ok(Engine { docker })
    }

    async fn pull_if_missing(&self, image: &str) -> Result<(), String> {
        match self
            .docker
            .inspect_image(image, None::<InspectImageOptions>)
            .await
        {
            Ok(_) => return Ok(()),
            Err(BollardError::DockerResponseServerError {
                status_code: 404, ..
            }) => {}
            Err(e) => return Err(describe(e)),
        }
        let mut options = CreateImageOptionsBuilder::default().from_image(image);
        let repository = image.rsplit('/').next().unwrap_or(image);
        if !repository.contains([':', '@']) {
            options = options.tag("latest");
        }
        let mut stream = self.docker.create_image(Some(options.build()), None, None);
        while let Some(progress) = stream.next().await {
            progress.map_err(describe)?;
        }
        Ok(())
    }
}

pub(crate) fn describe(error: BollardError) -> String {
    match error {
        BollardError::DockerStreamError { error } => error,
        BollardError::DockerResponseServerError { message, .. } => message,
        other => other.to_string(),
    }
}

#[async_trait]
impl Docker for Engine {
    async fn create(&self, spec: &ContainerSpec) -> Result<String, String> {
        self.pull_if_missing(&spec.image).await?;
        let body = ContainerCreateBody {
            image: Some(spec.image.clone()),
            entrypoint: Some(vec!["tail".into()]),
            cmd: Some(vec!["-f".into(), "/dev/null".into()]),
            labels: Some(spec.labels.clone().into_iter().collect()),
            env: Some(spec.env.clone()),
            host_config: Some(HostConfig {
                init: Some(true),
                network_mode: spec.network.clone(),
                restart_policy: Some(RestartPolicy {
                    name: Some(RestartPolicyNameEnum::UNLESS_STOPPED),
                    maximum_retry_count: None,
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let created = self
            .docker
            .create_container(None::<CreateContainerOptions>, body)
            .await
            .map_err(describe)?;
        if let Err(e) = self.docker.start_container(&created.id, None).await {
            let _ = self.remove(&created.id).await;
            return Err(describe(e));
        }
        Ok(created.id)
    }

    async fn list(&self, provider: &str) -> Result<Vec<Found>, String> {
        let filters = HashMap::from([(
            "label".to_string(),
            vec![format!("{PROVIDER_LABEL}={provider}")],
        )]);
        let options = ListContainersOptionsBuilder::default()
            .all(true)
            .filters(&filters)
            .build();
        let containers = self
            .docker
            .list_containers(Some(options))
            .await
            .map_err(describe)?;
        Ok(containers
            .into_iter()
            .filter_map(|c| {
                let labels = c.labels?;
                Some(Found {
                    workbench_id: labels.get(WORKBENCH_LABEL)?.clone(),
                    offer: labels.get(OFFER_LABEL)?.clone(),
                    container_id: c.id?,
                    running: c.state.is_some_and(|s| s.to_string() == "running"),
                })
            })
            .collect())
    }

    async fn remove(&self, container_id: &str) -> Result<(), String> {
        let options = RemoveContainerOptionsBuilder::default().force(true).build();
        match self
            .docker
            .remove_container(container_id, Some(options))
            .await
        {
            Ok(()) => Ok(()),
            Err(BollardError::DockerResponseServerError {
                status_code: 404, ..
            }) => Ok(()),
            Err(e) => Err(describe(e)),
        }
    }

    async fn restart(&self, container_id: &str) -> Result<(), String> {
        self.docker
            .restart_container(container_id, None::<RestartContainerOptions>)
            .await
            .map_err(describe)
    }

    async fn exec(&self, spec: &ExecSpec) -> Result<Process, String> {
        let options = CreateExecOptions {
            attach_stdin: Some(true),
            attach_stdout: Some(true),
            attach_stderr: Some(true),
            tty: Some(false),
            env: Some(spec.env.clone()),
            cmd: Some(spec.command.clone()),
            ..Default::default()
        };
        let created = self
            .docker
            .create_exec(&spec.container_id, options)
            .await
            .map_err(describe)?;
        let start = StartExecOptions {
            detach: false,
            tty: false,
            output_capacity: Some(MAX_FRAME),
        };
        let started = self
            .docker
            .start_exec(&created.id, Some(start))
            .await
            .map_err(describe)?;
        let StartExecResults::Attached { output, input } = started else {
            return Err("Docker did not attach to the process".into());
        };
        let stdout = output
            .filter_map(|frame| async move {
                match frame {
                    Ok(LogOutput::StdOut { message }) => Some(Ok(message.to_vec())),
                    Ok(LogOutput::StdErr { message }) => {
                        tracing::debug!(stderr = %String::from_utf8_lossy(&message), "the agent wrote to stderr");
                        None
                    }
                    Ok(_) => None,
                    Err(e) => Some(Err(describe(e))),
                }
            })
            .boxed();
        let docker = self.docker.clone();
        let exec_id = created.id;
        let exit = Box::pin(async move {
            for _ in 0..100 {
                match docker.inspect_exec(&exec_id).await {
                    Ok(inspected) if inspected.running == Some(false) => {
                        return Exit::Gone(inspected.exit_code);
                    }
                    Ok(_) => tokio::time::sleep(Duration::from_millis(100)).await,
                    Err(_) => break,
                }
            }
            Exit::Running
        });
        Ok(Process {
            stdin: input,
            stdout,
            exit,
            stop: None,
        })
    }

    async fn run(&self, spec: &RunSpec) -> Result<Ran, String> {
        command::run(&self.docker, spec).await
    }

    async fn write_file(&self, spec: &FileSpec, body: Body) -> Result<(), String> {
        file::write(&self.docker, spec, body).await
    }

    async fn read_file(&self, spec: &FileSpec) -> Result<(u64, Body), String> {
        file::read(&self.docker, spec).await
    }
}
