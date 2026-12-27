use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::mpsc::UnboundedSender;
use tokio::time::{Instant, timeout_at};

use crate::agent::{Agent, Delivery, Limits};
use crate::command;
use crate::config::{Api, Config, Ducktory, Harnesses, Model, Offer, Workbenches, read_env_file};
use crate::docker::{
    ContainerSpec, Docker, ExecSpec, FileSpec, OFFER_LABEL, PROVIDER_LABEL, Ran, RunSpec,
    WORKBENCH_LABEL,
};
use crate::file;
use crate::local;
use crate::rpc::{
    self, COMMAND_TIMED_OUT, INVALID_PARAMS, METHOD_NOT_FOUND, NO_CAPACITY, Request, RpcError,
    TRANSFER_FAILED, UNKNOWN_AGENT, UNKNOWN_OFFER, UNKNOWN_WORKBENCH, UNSUPPORTED_HARNESS,
};

pub type Out = UnboundedSender<String>;
pub type After = Pin<Box<dyn Future<Output = ()> + Send>>;

pub struct Reply {
    pub result: Result<Value, RpcError>,
    pub after: Option<After>,
    pub sent: bool,
}

impl From<Result<Value, RpcError>> for Reply {
    fn from(result: Result<Value, RpcError>) -> Self {
        Reply {
            result,
            after: None,
            sent: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum State {
    Creating,
    Ready,
    Failed,
}

const NOT_RUNNING: &str = "The container is not running";

#[derive(Debug, Clone)]
struct Workbench {
    offer: String,
    state: State,
    message: Option<String>,
    container: Option<String>,
    generation: u64,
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

    fn holds_capacity(&self) -> bool {
        self.state != State::Failed || self.container.is_some()
    }
}

fn reference(container_id: &str) -> String {
    format!("docker:{}", &container_id[..container_id.len().min(12)])
}

#[derive(Default)]
struct Inner {
    provider_id: Option<String>,
    conn: Option<Out>,
    generation: u64,
    workbenches: BTreeMap<String, Workbench>,
    agents: BTreeMap<String, Arc<Agent>>,
    locks: HashMap<String, Arc<tokio::sync::Mutex<()>>>,
}

const MAX_TIMEOUT_MILLISECONDS: u64 = 3_600_000;

pub struct Provider {
    matara_url: String,
    offers: Vec<Offer>,
    harnesses: Harnesses,
    workbenches: Workbenches,
    agent_executable: PathBuf,
    limits: Limits,
    offers_json: Value,
    docker: Arc<dyn Docker>,
    http: reqwest::Client,
    inner: Mutex<Inner>,
    adopted: tokio::sync::Mutex<Option<String>>,
}

pub(crate) fn data_dir(ducktory: &Ducktory, workbench: &str) -> Result<PathBuf, String> {
    if workbench.is_empty()
        || !workbench
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(format!(
            "the Workbench id {workbench:?} cannot name a folder"
        ));
    }
    Ok(ducktory.data_dir.join(workbench))
}

/// The `inference` of `agent/start`: where an Extension offers this agent its model.
#[derive(Deserialize)]
pub(crate) struct Inference {
    path: String,
    api: Api,
    key: String,
    model: OfferedModel,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OfferedModel {
    id: String,
    input: Option<f64>,
    output: Option<f64>,
    cached_read: Option<f64>,
    cached_write: Option<f64>,
    context_window: Option<u64>,
}

impl From<OfferedModel> for Model {
    fn from(offered: OfferedModel) -> Model {
        Model {
            id: offered.id,
            input: offered.input,
            output: offered.output,
            cached_read: offered.cached_read,
            cached_write: offered.cached_write,
            context_window: offered.context_window,
        }
    }
}

/// `path` at the Matara the provider's WebSocket is connected to.
fn at_matara(matara_url: &str, path: &str) -> Result<String, String> {
    let (scheme, rest) = matara_url
        .split_once("://")
        .ok_or("matara_url has no scheme")?;
    let host = rest.split('/').next().unwrap_or(rest);
    let scheme = if scheme == "wss" { "https" } else { "http" };
    Ok(format!("{scheme}://{host}{path}"))
}

/// The model's variables from `agent/start`, or from the configuration without `inference`.
fn model_env(
    ducktory: &Ducktory,
    matara_url: &str,
    inference: Option<Inference>,
) -> Result<Vec<(String, String)>, String> {
    let (mut env, base_url, api, models) = match inference {
        Some(offered) => (
            vec![("DUCKTORY_API_KEY".to_string(), offered.key)],
            at_matara(matara_url, &offered.path)?,
            offered.api,
            vec![offered.model.into()],
        ),
        None => {
            let (Some(env_file), Some(base_url)) = (&ducktory.env_file, &ducktory.base_url) else {
                return Err("the provider has no model of its own for the Ducktory Harness, and the Station names no Extension for it".into());
            };
            let env: Vec<(String, String)> = read_env_file(env_file)?
                .into_iter()
                .filter_map(|line| {
                    line.split_once('=')
                        .map(|(n, v)| (n.to_string(), v.to_string()))
                })
                .collect();
            if !env
                .iter()
                .any(|(name, value)| name == "DUCKTORY_API_KEY" && !value.trim().is_empty())
            {
                return Err(format!(
                    "DUCKTORY_API_KEY is not set in {}",
                    env_file.display()
                ));
            }
            (env, base_url.clone(), ducktory.api, ducktory.models.clone())
        }
    };
    let models = serde_json::to_string(&models).map_err(|e| e.to_string())?;
    env.extend([
        ("DUCKTORY_BASE_URL".into(), base_url),
        ("DUCKTORY_API".into(), api.name().into()),
        ("DUCKTORY_MODELS".into(), models),
    ]);
    Ok(env)
}

pub(crate) fn ducktory_env(
    ducktory: &Ducktory,
    container: &str,
    data: &Path,
    matara_url: &str,
    inference: Option<Inference>,
) -> Result<Vec<(String, String)>, String> {
    let mut env = model_env(ducktory, matara_url, inference)?;
    env.extend([
        ("DUCKTORY_CONTAINER".into(), container.to_string()),
        (
            "DUCKTORY_DATA_DIR".into(),
            data.to_string_lossy().into_owned(),
        ),
        (
            "DUCKTORY_MAX_MODEL_CALLS".into(),
            ducktory.max_model_calls.to_string(),
        ),
        (
            "DUCKTORY_TURN_TIMEOUT_SECONDS".into(),
            ducktory.turn_timeout_seconds.to_string(),
        ),
    ]);
    Ok(env)
}

fn string_param(params: &Value, name: &str) -> Result<String, RpcError> {
    match params.get(name) {
        Some(Value::String(s)) if !s.is_empty() => Ok(s.clone()),
        _ => Err(RpcError::new(INVALID_PARAMS)),
    }
}

fn timeout_param(params: &Value) -> Result<Duration, RpcError> {
    params
        .get("timeoutMs")
        .and_then(Value::as_u64)
        .filter(|ms| (1..=MAX_TIMEOUT_MILLISECONDS).contains(ms))
        .map(Duration::from_millis)
        .ok_or(RpcError::new(INVALID_PARAMS))
}

fn url_param(params: &Value, name: &str) -> Result<reqwest::Url, RpcError> {
    reqwest::Url::parse(&string_param(params, name)?)
        .ok()
        .filter(|url| matches!(url.scheme(), "http" | "https"))
        .ok_or(RpcError::new(INVALID_PARAMS))
}

fn without_url(error: reqwest::Error) -> String {
    let error = error.without_url();
    let mut reason = error.to_string();
    let mut source = std::error::Error::source(&error);
    while let Some(cause) = source {
        reason = format!("{reason}: {cause}");
        source = cause.source();
    }
    reason
}

fn run_spec(params: &Value, container_id: String) -> Result<RunSpec, RpcError> {
    let invalid = || RpcError::new(INVALID_PARAMS);
    let command: Vec<String> = params
        .get("command")
        .and_then(Value::as_array)
        .ok_or_else(invalid)?
        .iter()
        .map(|part| part.as_str().map(str::to_string).ok_or_else(invalid))
        .collect::<Result<_, _>>()?;
    if command.is_empty() {
        return Err(invalid());
    }
    let stdin = match params.get("stdin") {
        None => None,
        Some(Value::String(text)) => Some(text.clone().into_bytes()),
        Some(_) => return Err(invalid()),
    };
    let env = match params.get("env") {
        None => Vec::new(),
        Some(Value::Object(variables)) => variables
            .iter()
            .map(|(name, value)| match value.as_str() {
                Some(value) if !name.is_empty() && !name.contains('=') => {
                    Ok(format!("{name}={value}"))
                }
                _ => Err(invalid()),
            })
            .collect::<Result<_, _>>()?,
        Some(_) => return Err(invalid()),
    };
    Ok(RunSpec {
        container_id,
        command,
        stdin,
        env,
        within: timeout_param(params)?,
    })
}

impl Provider {
    pub fn new(
        config: &Config,
        docker: Arc<dyn Docker>,
        agent_executable: PathBuf,
        http: reqwest::Client,
    ) -> Arc<Provider> {
        let limits = Limits {
            messages: config.kept_messages,
            bytes: config.kept_mebibytes << 20,
            ack_interval: std::time::Duration::from_millis(config.ack_interval_milliseconds),
        };
        Provider::with_limits(config, docker, agent_executable, http, limits)
    }

    pub fn with_limits(
        config: &Config,
        docker: Arc<dyn Docker>,
        agent_executable: PathBuf,
        http: reqwest::Client,
        limits: Limits,
    ) -> Arc<Provider> {
        let offers = config
            .offers
            .iter()
            .map(|o| json!({"name": o.name, "labels": o.labels, "capacity": o.capacity}))
            .collect::<Vec<_>>();
        Arc::new(Provider {
            matara_url: config.matara_url.clone(),
            offers: config.offers.clone(),
            harnesses: config.harnesses.clone(),
            workbenches: config.workbenches.clone(),
            agent_executable,
            limits,
            offers_json: json!({ "offers": offers }),
            docker,
            http,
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
        if let Err(e) = self.sync(false).await {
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

    pub fn notification(&self, method: &str, params: &Value) -> bool {
        if method != "agent/message" && method != "messages/ack" {
            return true;
        }
        let Some(id) = params.get("workbenchId").and_then(Value::as_str) else {
            return true;
        };
        let agent = self.inner.lock().unwrap().agents.get(id).cloned();
        if method == "messages/ack" {
            if let (Some(agent), Some(last)) =
                (agent, params.get("lastReceived").and_then(Value::as_u64))
            {
                agent.confirm(last);
            }
            return true;
        }
        !matches!(
            agent.map(|agent| agent.deliver(params)),
            Some(Delivery::OutOfOrder)
        )
    }

    fn notify(&self, method: &str, params: Value) {
        if let Some(conn) = &self.inner.lock().unwrap().conn {
            let _ = conn.send(rpc::notification(method, params));
        }
    }

    fn lock_for(&self, id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut inner = self.inner.lock().unwrap();
        Arc::clone(inner.locks.entry(id.to_string()).or_default())
    }

    async fn sync(&self, refresh: bool) -> Result<(), RpcError> {
        let mut adopted = self.adopted.lock().await;
        let Some(id) = self.inner.lock().unwrap().provider_id.clone() else {
            return Err(RpcError::internal("not initialized"));
        };
        let first = adopted.as_deref() != Some(&id);
        if !first && !refresh {
            return Ok(());
        }
        let known: BTreeSet<String> = self
            .inner
            .lock()
            .unwrap()
            .workbenches
            .values()
            .filter_map(|w| w.container.clone())
            .collect();
        let found = self.docker.list(&id).await.map_err(RpcError::internal)?;
        let mut restarted = BTreeMap::new();
        if first {
            for f in &found {
                restarted.insert(
                    f.container_id.clone(),
                    self.docker.restart(&f.container_id).await,
                );
            }
        }
        let mut inner = self.inner.lock().unwrap();
        if first {
            inner.workbenches.clear();
            for agent in std::mem::take(&mut inner.agents).into_values() {
                agent.close();
            }
        }
        let present: BTreeSet<&str> = found.iter().map(|f| f.container_id.as_str()).collect();
        let gone: Vec<String> = inner
            .workbenches
            .iter()
            .filter(|(_, w)| {
                w.container
                    .as_ref()
                    .is_some_and(|c| known.contains(c) && !present.contains(c.as_str()))
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in gone {
            inner.workbenches.remove(&id);
            if let Some(agent) = inner.agents.remove(&id) {
                agent.close();
            }
        }
        for f in found {
            let (state, message) = match restarted.remove(&f.container_id) {
                Some(Err(e)) => (State::Failed, Some(e)),
                _ if f.running || first => (State::Ready, None),
                _ => (State::Failed, Some(NOT_RUNNING.to_string())),
            };
            inner.generation += 1;
            let generation = inner.generation;
            match inner.workbenches.get_mut(&f.workbench_id) {
                Some(w) if w.container.as_deref() == Some(&f.container_id) => {
                    if w.state != State::Creating {
                        w.state = state;
                        w.message = message;
                    }
                }
                Some(_) => {}
                None => {
                    inner.workbenches.insert(
                        f.workbench_id,
                        Workbench {
                            offer: f.offer,
                            state,
                            message,
                            container: Some(f.container_id),
                            generation,
                        },
                    );
                }
            }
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
            "workbench/exec" => self.run_command(&request.id, params).await.into(),
            "file/write" => self.write_file(params).await.into(),
            "file/read" => self.read_file(params).await.into(),
            "agent/start" => self.start_agent(params).await.into(),
            "agent/stop" => self.stop_agent(params).await.into(),
            "agent/attach" => self.attach(request, out).await,
            _ => Err(RpcError::new(METHOD_NOT_FOUND)).into(),
        }
    }

    async fn list(&self) -> Result<Value, RpcError> {
        self.sync(true).await?;
        let inner = self.inner.lock().unwrap();
        let list: Vec<Value> = inner.workbenches.iter().map(|(id, w)| w.json(id)).collect();
        Ok(json!({ "workbenches": list }))
    }

    async fn create(self: &Arc<Self>, params: &Value) -> Reply {
        let prepared = async {
            let id = string_param(params, "workbenchId")?;
            let offer_name = string_param(params, "offer")?;
            let access_token = string_param(params, "accessToken")?;
            let matara_url = at_matara(&self.matara_url, "").map_err(RpcError::internal)?;
            let env = vec![
                format!("MATARA_URL={matara_url}"),
                format!("MATARA_TOKEN={access_token}"),
            ];
            self.sync(false).await?;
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
                .filter(|w| w.offer == offer.name && w.holds_capacity())
                .count();
            if used >= offer.capacity as usize {
                return Err(RpcError::new(NO_CAPACITY));
            }
            inner.generation += 1;
            let generation = inner.generation;
            inner.workbenches.insert(
                id.clone(),
                Workbench {
                    offer: offer.name.clone(),
                    state: State::Creating,
                    message: None,
                    container: None,
                    generation,
                },
            );
            let provider_id = inner.provider_id.clone().unwrap_or_default();
            Ok(Some((id, offer.clone(), env, provider_id, generation)))
        }
        .await;
        match prepared {
            Err(e) => Err(e).into(),
            Ok(None) => Ok(json!({})).into(),
            Ok(Some((id, offer, env, provider_id, generation))) => {
                let provider = Arc::clone(self);
                Reply {
                    result: Ok(json!({})),
                    after: Some(Box::pin(async move {
                        provider
                            .provision(id, offer, env, provider_id, generation)
                            .await
                    })),
                    sent: false,
                }
            }
        }
    }

    async fn provision(
        &self,
        id: String,
        offer: Offer,
        env: Vec<String>,
        provider_id: String,
        generation: u64,
    ) {
        let mut labels = self.workbenches.labels.clone();
        labels.extend([
            (PROVIDER_LABEL.to_string(), provider_id),
            (WORKBENCH_LABEL.to_string(), id.clone()),
            (OFFER_LABEL.to_string(), offer.name),
        ]);
        let spec = ContainerSpec {
            image: offer.image,
            labels,
            network: self.workbenches.network.clone(),
            env,
        };
        let outcome = self.docker.create(&spec).await;
        let (changed, orphan) = {
            let mut inner = self.inner.lock().unwrap();
            match inner
                .workbenches
                .get_mut(&id)
                .filter(|w| w.generation == generation)
            {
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
        self.sync(false).await?;
        let lock = self.lock_for(&id);
        let _exclusive = lock.lock().await;
        let (container, agent) = {
            let mut inner = self.inner.lock().unwrap();
            let Some(w) = inner.workbenches.get(&id) else {
                return Ok(json!({}));
            };
            let container = w.container.clone();
            if container.is_none() {
                inner.workbenches.remove(&id);
            }
            (container, inner.agents.remove(&id))
        };
        if let Some(agent) = agent {
            agent.close();
        }
        if let Some(container) = container {
            self.docker
                .remove(&container)
                .await
                .map_err(RpcError::internal)?;
            self.inner.lock().unwrap().workbenches.remove(&id);
        }
        if let Some(ducktory) = &self.harnesses.ducktory
            && let Ok(data) = data_dir(ducktory, &id)
            && let Err(e) = tokio::fs::remove_dir_all(&data).await
            && e.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(workbench = %id, error = %e, "cannot delete the agent's data");
        }
        Ok(json!({}))
    }

    fn ready_container(&self, id: &str) -> Result<String, RpcError> {
        let inner = self.inner.lock().unwrap();
        let workbench = inner
            .workbenches
            .get(id)
            .ok_or(RpcError::new(UNKNOWN_WORKBENCH))?;
        match (&workbench.state, &workbench.container) {
            (State::Ready, Some(container)) => Ok(container.clone()),
            _ => Err(RpcError::internal("The Workbench is not ready")),
        }
    }

    async fn run_command(&self, request_id: &Value, params: &Value) -> Result<Value, RpcError> {
        let id = string_param(params, "workbenchId")?;
        self.sync(false).await?;
        let spec = run_spec(params, self.ready_container(&id)?)?;
        let outcome = self.docker.run(&spec).await;
        if !self.inner.lock().unwrap().workbenches.contains_key(&id) {
            return Err(RpcError::new(UNKNOWN_WORKBENCH));
        }
        match outcome.map_err(RpcError::internal)? {
            Ran::TimedOut => Err(RpcError::new(COMMAND_TIMED_OUT)),
            Ran::Exited {
                exit_code,
                stdout,
                stderr,
                unread,
            } => Ok(command::result(
                request_id, exit_code, stdout, stderr, unread,
            )),
        }
    }

    async fn write_file(&self, params: &Value) -> Result<Value, RpcError> {
        let id = string_param(params, "workbenchId")?;
        let path = string_param(params, "path")?;
        let from = url_param(params, "from")?;
        let deadline = Instant::now() + timeout_param(params)?;
        self.sync(false).await?;
        let container_id = self.ready_container(&id)?;
        let written = self.fetch_into(container_id, path, from, deadline).await;
        if !self.inner.lock().unwrap().workbenches.contains_key(&id) {
            return Err(RpcError::new(UNKNOWN_WORKBENCH));
        }
        written.map_err(|reason| RpcError::new(TRANSFER_FAILED).with_data(reason))?;
        Ok(json!({}))
    }

    async fn fetch_into(
        &self,
        container_id: String,
        path: String,
        from: reqwest::Url,
        deadline: Instant,
    ) -> Result<(), String> {
        let response = timeout_at(deadline, self.http.get(from).send())
            .await
            .map_err(|_| file::timed_out())?
            .map_err(without_url)?;
        if !response.status().is_success() {
            return Err(format!("the address answered {}", response.status()));
        }
        let body = response
            .bytes_stream()
            .map(|chunk| chunk.map(|bytes| bytes.to_vec()).map_err(without_url))
            .boxed();
        let spec = FileSpec {
            container_id,
            path,
            within: deadline.saturating_duration_since(Instant::now()),
        };
        self.docker.write_file(&spec, body).await
    }

    async fn read_file(&self, params: &Value) -> Result<Value, RpcError> {
        let id = string_param(params, "workbenchId")?;
        let path = string_param(params, "path")?;
        let to = url_param(params, "to")?;
        let deadline = Instant::now() + timeout_param(params)?;
        self.sync(false).await?;
        let container_id = self.ready_container(&id)?;
        let sent = self.send_from(container_id, path, to, deadline).await;
        if !self.inner.lock().unwrap().workbenches.contains_key(&id) {
            return Err(RpcError::new(UNKNOWN_WORKBENCH));
        }
        let bytes = sent.map_err(|reason| RpcError::new(TRANSFER_FAILED).with_data(reason))?;
        Ok(json!({"bytes": bytes}))
    }

    async fn send_from(
        &self,
        container_id: String,
        path: String,
        to: reqwest::Url,
        deadline: Instant,
    ) -> Result<u64, String> {
        let spec = FileSpec {
            container_id,
            path,
            within: deadline.saturating_duration_since(Instant::now()),
        };
        let (bytes, body) = timeout_at(deadline, self.docker.read_file(&spec))
            .await
            .map_err(|_| file::timed_out())??;
        let request = self
            .http
            .put(to)
            .header(reqwest::header::CONTENT_LENGTH, bytes)
            .body(reqwest::Body::wrap_stream(body));
        let response = timeout_at(deadline, request.send())
            .await
            .map_err(|_| file::timed_out())?
            .map_err(without_url)?;
        if !response.status().is_success() {
            return Err(format!("the address answered {}", response.status()));
        }
        Ok(bytes)
    }

    async fn start_agent(self: &Arc<Self>, params: &Value) -> Result<Value, RpcError> {
        let id = string_param(params, "workbenchId")?;
        let harness_name = string_param(params, "harness")?;
        let inference = match params.get("inference") {
            None => None,
            Some(_) if harness_name != "ducktory" => {
                return Err(RpcError::new(UNSUPPORTED_HARNESS));
            }
            Some(offered) => {
                Some(Inference::deserialize(offered).map_err(|_| RpcError::new(INVALID_PARAMS))?)
            }
        };
        self.sync(false).await?;
        let lock = self.lock_for(&id);
        let _exclusive = lock.lock().await;
        let container = self.ready_container(&id)?;
        let (container, exited) = {
            let mut inner = self.inner.lock().unwrap();
            match inner.agents.get(&id) {
                Some(agent) if !agent.has_exited() => return Ok(json!({})),
                Some(_) => (container, inner.agents.remove(&id)),
                None => (container, None),
            }
        };
        if let Some(agent) = exited {
            tracing::info!(workbench = %id, "starting a new agent after the last one exited; restarting the container to end what it left");
            agent.close();
            self.docker
                .restart(&container)
                .await
                .map_err(RpcError::internal)?;
        }
        let process = if harness_name == "ducktory"
            && let Some(ducktory) = &self.harnesses.ducktory
        {
            let fail = |e: String| {
                tracing::error!(workbench = %id, error = %e, "cannot start the Ducktory agent");
                RpcError::internal(e)
            };
            let data = data_dir(ducktory, &id).map_err(fail)?;
            tokio::fs::create_dir_all(&data)
                .await
                .map_err(|e| fail(format!("cannot create {}: {e}", data.display())))?;
            let env = ducktory_env(ducktory, &container, &data, &self.matara_url, inference)
                .map_err(fail)?;
            local::spawn(&self.agent_executable, &env).map_err(|e| {
                tracing::error!(workbench = %id, error = %e, "cannot start the Ducktory agent");
                RpcError::internal(e)
            })?
        } else {
            let harness = self
                .harnesses
                .commands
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
            self.docker.exec(&spec).await.map_err(RpcError::internal)?
        };
        let provider = Arc::clone(self);
        let workbench_id = id.clone();
        let lost = Arc::new(move || {
            let provider = Arc::clone(&provider);
            let id = workbench_id.clone();
            tokio::spawn(async move { provider.lose_agent(&id).await });
        });
        let agent = Agent::start(id.clone(), process, self.limits, lost);
        self.inner.lock().unwrap().agents.insert(id, agent);
        Ok(json!({}))
    }

    async fn stop_agent(&self, params: &Value) -> Result<Value, RpcError> {
        let id = string_param(params, "workbenchId")?;
        self.sync(false).await?;
        let lock = self.lock_for(&id);
        let _exclusive = lock.lock().await;
        let (agent, container) = {
            let inner = self.inner.lock().unwrap();
            let workbench = inner
                .workbenches
                .get(&id)
                .ok_or(RpcError::new(UNKNOWN_WORKBENCH))?;
            (inner.agents.get(&id).cloned(), workbench.container.clone())
        };
        let Some(agent) = agent else {
            return Ok(json!({}));
        };
        agent.close_and_wait().await;
        if let Some(container) = container {
            self.docker
                .restart(&container)
                .await
                .map_err(RpcError::internal)?;
        }
        self.inner.lock().unwrap().agents.remove(&id);
        Ok(json!({}))
    }

    async fn lose_agent(&self, id: &str) {
        let lock = self.lock_for(id);
        let _exclusive = lock.lock().await;
        let (agent, container) = {
            let mut inner = self.inner.lock().unwrap();
            let container = inner.workbenches.get(id).and_then(|w| w.container.clone());
            (inner.agents.remove(id), container)
        };
        let Some(agent) = agent else { return };
        tracing::warn!(workbench = %id, "the agent was lost; restarting the container to end what is left");
        if let Some(container) = container
            && let Err(e) = self.docker.restart(&container).await
        {
            tracing::error!(workbench = %id, error = %e, "cannot restart the container");
        }
        agent.gone();
    }

    async fn attach(&self, request: &Request, out: &Out) -> Reply {
        let params = &request.params;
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
            Ok((agent, last))
        })();
        let result = prepared.and_then(|(agent, last)| agent.attach(&request.id, out, last));
        match result {
            Ok(()) => Reply {
                result: Ok(Value::Null),
                after: None,
                sent: true,
            },
            Err(e) => Err(e).into(),
        }
    }
}
