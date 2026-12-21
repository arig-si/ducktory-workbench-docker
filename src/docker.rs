use std::collections::{BTreeMap, HashMap};

use async_trait::async_trait;
use bollard::errors::Error as BollardError;
use bollard::models::{ContainerCreateBody, HostConfig, RestartPolicy, RestartPolicyNameEnum};
use bollard::query_parameters::{
    CreateContainerOptions, CreateImageOptionsBuilder, InspectImageOptions,
    ListContainersOptionsBuilder, RemoveContainerOptionsBuilder,
};
use futures_util::StreamExt;

pub const PROVIDER_LABEL: &str = "si.arig.ducktory.workbench-provider";
pub const WORKBENCH_LABEL: &str = "si.arig.ducktory.workbench-id";
pub const OFFER_LABEL: &str = "si.arig.ducktory.offer";

#[derive(Debug, Clone, PartialEq)]
pub struct ContainerSpec {
    pub image: String,
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Found {
    pub workbench_id: String,
    pub offer: String,
    pub container_id: String,
    pub running: bool,
}

#[async_trait]
pub trait Docker: Send + Sync {
    async fn create(&self, spec: &ContainerSpec) -> Result<String, String>;
    async fn list(&self, provider: &str) -> Result<Vec<Found>, String>;
    async fn remove(&self, container_id: &str) -> Result<(), String>;
}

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

fn describe(error: BollardError) -> String {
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
            host_config: Some(HostConfig {
                init: Some(true),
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
}
