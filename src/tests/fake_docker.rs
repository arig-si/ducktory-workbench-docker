use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;

use crate::docker::{ContainerSpec, Docker, Found, OFFER_LABEL, PROVIDER_LABEL, WORKBENCH_LABEL};

#[derive(Default)]
pub struct FakeDocker {
    pub containers: Mutex<BTreeMap<String, (ContainerSpec, bool)>>,
    pub fail_with: Mutex<Option<String>>,
    pub delay: Mutex<Duration>,
    pub created: Mutex<u32>,
}

impl FakeDocker {
    pub fn preexisting(
        &self,
        provider: &str,
        workbench: &str,
        offer: &str,
        running: bool,
    ) -> String {
        let id = format!(
            "{:0>64}",
            workbench.len() * 7919 + self.containers.lock().unwrap().len()
        );
        let labels = BTreeMap::from([
            (PROVIDER_LABEL.to_string(), provider.to_string()),
            (WORKBENCH_LABEL.to_string(), workbench.to_string()),
            (OFFER_LABEL.to_string(), offer.to_string()),
        ]);
        let spec = ContainerSpec {
            image: "x".into(),
            labels,
        };
        self.containers
            .lock()
            .unwrap()
            .insert(id.clone(), (spec, running));
        id
    }
}

#[async_trait]
impl Docker for FakeDocker {
    async fn create(&self, spec: &ContainerSpec) -> Result<String, String> {
        let delay = *self.delay.lock().unwrap();
        tokio::time::sleep(delay).await;
        if let Some(message) = self.fail_with.lock().unwrap().clone() {
            return Err(message);
        }
        let mut containers = self.containers.lock().unwrap();
        *self.created.lock().unwrap() += 1;
        let id = format!(
            "{:0>64x}",
            0xabc000 + containers.len() as u64 * 17 + *self.created.lock().unwrap() as u64
        );
        containers.insert(id.clone(), (spec.clone(), true));
        Ok(id)
    }

    async fn list(&self, provider: &str) -> Result<Vec<Found>, String> {
        Ok(self
            .containers
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, (spec, _))| spec.labels[PROVIDER_LABEL] == provider)
            .map(|(id, (spec, running))| Found {
                workbench_id: spec.labels[WORKBENCH_LABEL].clone(),
                offer: spec.labels[OFFER_LABEL].clone(),
                container_id: id.clone(),
                running: *running,
            })
            .collect())
    }

    async fn remove(&self, container_id: &str) -> Result<(), String> {
        self.containers.lock().unwrap().remove(container_id);
        Ok(())
    }
}
