use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use tokio::sync::mpsc::UnboundedSender;

use crate::agent::{Agent, Limits};
use crate::config::{Config, Harness, Offer, read_env_file};
use crate::docker::{
    ContainerSpec, Docker, ExecSpec, OFFER_LABEL, PROVIDER_LABEL, WORKBENCH_LABEL,
};
use crate::rpc::{
    self, INVALID_PARAMS, METHOD_NOT_FOUND, NO_CAPACITY, Request, RpcError, UNKNOWN_AGENT,
    UNKNOWN_OFFER, UNKNOWN_WORKBENCH, UNSUPPORTED_HARNESS,
};

pub type Out = UnboundedSender<String>;
pub type After = Pin<Box<dyn Future<Output = ()> + Send>>;

pub struct Reply {
    pub result: Result<Value, RpcError>,
    pub after: Option<After>,
}

impl From<Result<Value, RpcError>> for Reply {
    fn from(result: Result<Value, RpcError>) -> Self {
        Reply {
            result,
            after: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum State {
    Creating,
    Ready,
    Failed,
}

#[derive(Debug, Clone)]
struct Workbench {
    offer: String,
    state: State,
    message: Option<String>,
    container: Option<String>,
}

impl Workbench {
    fn json(&self, id: &str) -> Value {
        let state = match self.state {
            State::Creating => "creating",
            State::Ready => "ready",
            State::Failed => "failed",
        };
        let mut value = json!({"workbenchId": id, "offer": self.offer, "state": state});
        if let Some(container) = &self.container {
            value["reference"] = json!(reference(container));
        }
        if let Some(message) = &self.message {
            value["message"] = json!(message);
        }
        value
    }
}

fn reference(container_id: &str) -> String {
    format!("docker:{}", &container_id[..container_id.len().min(12)])
}

#[derive(Default)]
struct Inner {
    provider_id: Option<String>,
    conn: Option<Out>,
    workbenches: BTreeMap<String, Workbench>,
    agents: BTreeMap<String, Arc<Agent>>,
}

pub struct Provider {
    offers: Vec<Offer>,
    harnesses: BTreeMap<String, Harness>,
    limits: Limits,
    starting: tokio::sync::Mutex<()>,
    offers_json: Value,
    docker: Arc<dyn Docker>,
    inner: Mutex<Inner>,
    adopted: tokio::sync::Mutex<Option<String>>,
}

fn string_param(params: &Value, name: &str) -> Result<String, RpcError> {
    match params.get(name) {
        Some(Value::String(s)) if !s.is_empty() => Ok(s.clone()),
        _ => Err(RpcError::new(INVALID_PARAMS)),
    }
}

impl Provider {
    pub fn new(config: &Config, docker: Arc<dyn Docker>) -> Arc<Provider> {
        Provider::with_limits(config, docker, Limits::default())
    }

    pub fn with_limits(config: &Config, docker: Arc<dyn Docker>, limits: Limits) -> Arc<Provider> {
        let offers = config
            .offers
            .iter()
            .map(|o| json!({"name": o.name, "labels": o.labels, "capacity": o.capacity}))
            .collect::<Vec<_>>();
        Arc::new(Provider {
            offers: config.offers.clone(),
            harnesses: config.harnesses.clone(),
            limits,
            starting: tokio::sync::Mutex::new(()),
            offers_json: json!({ "offers": offers }),
            docker,
            inner: Mutex::default(),
            adopted: tokio::sync::Mutex::new(None),
        })
    }

    pub async fn connected(&self, provider_id: &str, out: Out) {
        {
            let mut inner = self.inner.lock().unwrap();
            inner.provider_id = Some(provider_id.to_string());
            inner.conn = Some(out);
        }
        if let Err(e) = self.adopt().await {
            tracing::error!(error = %e, "cannot find the Workbenches in Docker");
        }
    }

    pub fn disconnected(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.conn = None;
        for agent in inner.agents.values() {
            agent.detach();
        }
    }

    pub fn notification(&self, method: &str, params: &Value) {
        if method != "agent/message" {
            return;
        }
        let Some(id) = params.get("workbenchId").and_then(Value::as_str) else {
            return;
        };
        let agent = self.inner.lock().unwrap().agents.get(id).cloned();
        if let Some(agent) = agent {
            agent.deliver(params);
        }
    }

    fn notify(&self, method: &str, params: Value) {
        if let Some(conn) = &self.inner.lock().unwrap().conn {
            let _ = conn.send(rpc::notification(method, params));
        }
    }

    async fn adopt(&self) -> Result<(), RpcError> {
        let mut adopted = self.adopted.lock().await;
        let Some(id) = self.inner.lock().unwrap().provider_id.clone() else {
            return Err(RpcError::internal("not initialized"));
        };
        if adopted.as_deref() == Some(&id) {
            return Ok(());
        }
        let found = self.docker.list(&id).await.map_err(RpcError::internal)?;
        let mut inner = self.inner.lock().unwrap();
        inner.workbenches.clear();
        for f in found {
            let (state, message) = if f.running {
                (State::Ready, None)
            } else {
                (
                    State::Failed,
                    Some("The container is not running".to_string()),
                )
            };
            inner.workbenches.insert(
                f.workbench_id,
                Workbench {
                    offer: f.offer,
                    state,
                    message,
                    container: Some(f.container_id),
                },
            );
        }
        *adopted = Some(id);
        Ok(())
    }

    pub async fn handle(self: &Arc<Self>, request: &Request, out: &Out) -> Reply {
        let params = &request.params;
        match request.method.as_str() {
            "offers/list" => Ok(self.offers_json.clone()).into(),
            "workbench/list" => self.list().await.into(),
            "workbench/create" => self.create(params).await,
            "workbench/destroy" => self.destroy(params).await.into(),
            "agent/start" => self.start_agent(params).await.into(),
            "agent/attach" => self.attach(params, out).await,
            _ => Err(RpcError::new(METHOD_NOT_FOUND)).into(),
        }
    }

    async fn list(&self) -> Result<Value, RpcError> {
        self.adopt().await?;
        let inner = self.inner.lock().unwrap();
        let list: Vec<Value> = inner.workbenches.iter().map(|(id, w)| w.json(id)).collect();
        Ok(json!({ "workbenches": list }))
    }

    async fn create(self: &Arc<Self>, params: &Value) -> Reply {
        let prepared = async {
            let id = string_param(params, "workbenchId")?;
            let offer_name = string_param(params, "offer")?;
            self.adopt().await?;
            let offer = self
                .offers
                .iter()
                .find(|o| o.name == offer_name)
                .ok_or(RpcError::new(UNKNOWN_OFFER))?;
            let mut inner = self.inner.lock().unwrap();
            if inner.workbenches.contains_key(&id) {
                return Ok(None);
            }
            let used = inner
                .workbenches
                .values()
                .filter(|w| w.offer == offer.name && w.state != State::Failed)
                .count();
            if used >= offer.capacity as usize {
                return Err(RpcError::new(NO_CAPACITY));
            }
            inner.workbenches.insert(
                id.clone(),
                Workbench {
                    offer: offer.name.clone(),
                    state: State::Creating,
                    message: None,
                    container: None,
                },
            );
            let provider_id = inner.provider_id.clone().unwrap_or_default();
            Ok(Some((id, offer.clone(), provider_id)))
        }
        .await;
        match prepared {
            Err(e) => Err(e).into(),
            Ok(None) => Ok(json!({})).into(),
            Ok(Some((id, offer, provider_id))) => {
                let provider = Arc::clone(self);
                Reply {
                    result: Ok(json!({})),
                    after: Some(Box::pin(async move {
                        provider.provision(id, offer, provider_id).await
                    })),
                }
            }
        }
    }

    async fn provision(&self, id: String, offer: Offer, provider_id: String) {
        let spec = ContainerSpec {
            image: offer.image,
            labels: BTreeMap::from([
                (PROVIDER_LABEL.to_string(), provider_id),
                (WORKBENCH_LABEL.to_string(), id.clone()),
                (OFFER_LABEL.to_string(), offer.name),
            ]),
        };
        let outcome = self.docker.create(&spec).await;
        let (changed, orphan) = {
            let mut inner = self.inner.lock().unwrap();
            match inner.workbenches.get_mut(&id) {
                None => (None, outcome.ok()),
                Some(w) => {
                    match outcome {
                        Ok(container) => {
                            w.state = State::Ready;
                            w.container = Some(container);
                        }
                        Err(message) => {
                            tracing::warn!(workbench = %id, %message, "the Workbench failed");
                            w.state = State::Failed;
                            w.message = Some(message);
                        }
                    }
                    (Some(w.json(&id)), None)
                }
            }
        };
        if let Some(container) = orphan {
            let _ = self.docker.remove(&container).await;
        }
        if let Some(workbench) = changed {
            self.notify("workbench/changed", json!({ "workbench": workbench }));
        }
    }

    async fn destroy(&self, params: &Value) -> Result<Value, RpcError> {
        let id = string_param(params, "workbenchId")?;
        self.adopt().await?;
        let container = {
            let mut inner = self.inner.lock().unwrap();
            match inner.workbenches.get(&id) {
                None => return Ok(json!({})),
                Some(w) if w.container.is_none() => {
                    inner.workbenches.remove(&id);
                    return Ok(json!({}));
                }
                Some(w) => w.container.clone().unwrap_or_default(),
            }
        };
        self.docker
            .remove(&container)
            .await
            .map_err(RpcError::internal)?;
        let mut inner = self.inner.lock().unwrap();
        inner.workbenches.remove(&id);
        if let Some(agent) = inner.agents.remove(&id) {
            agent.close();
        }
        Ok(json!({}))
    }

    async fn start_agent(&self, params: &Value) -> Result<Value, RpcError> {
        let id = string_param(params, "workbenchId")?;
        let harness_name = string_param(params, "harness")?;
        self.adopt().await?;
        let _starting = self.starting.lock().await;
        let container = {
            let inner = self.inner.lock().unwrap();
            let workbench = inner
                .workbenches
                .get(&id)
                .ok_or(RpcError::new(UNKNOWN_WORKBENCH))?;
            if inner.agents.contains_key(&id) {
                return Ok(json!({}));
            }
            match (&workbench.state, &workbench.container) {
                (State::Ready, Some(container)) => container.clone(),
                _ => return Err(RpcError::internal("The Workbench is not ready")),
            }
        };
        let harness = self
            .harnesses
            .get(&harness_name)
            .ok_or(RpcError::new(UNSUPPORTED_HARNESS))?;
        let env = match &harness.env_file {
            Some(path) => read_env_file(path).map_err(RpcError::internal)?,
            None => Vec::new(),
        };
        let spec = ExecSpec {
            container_id: container,
            command: harness.command.clone(),
            env,
        };
        let process = self.docker.exec(&spec).await.map_err(RpcError::internal)?;
        let agent = Agent::start(id.clone(), process, self.limits);
        self.inner.lock().unwrap().agents.insert(id, agent);
        Ok(json!({}))
    }

    async fn attach(&self, params: &Value, out: &Out) -> Reply {
        let prepared = (|| {
            let id = string_param(params, "workbenchId")?;
            let last = params
                .get("lastReceived")
                .and_then(Value::as_u64)
                .ok_or(RpcError::new(INVALID_PARAMS))?;
            let inner = self.inner.lock().unwrap();
            if !inner.workbenches.contains_key(&id) {
                return Err(RpcError::new(UNKNOWN_WORKBENCH));
            }
            let agent = inner
                .agents
                .get(&id)
                .cloned()
                .ok_or(RpcError::new(UNKNOWN_AGENT))?;
            let received = agent.prepare_attach(last)?;
            Ok((agent, received))
        })();
        match prepared {
            Err(e) => Err(e).into(),
            Ok((agent, received)) => {
                let out = out.clone();
                Reply {
                    result: Ok(json!({"lastReceived": received})),
                    after: Some(Box::pin(async move { agent.attach(out) })),
                }
            }
        }
    }
}
