use agent_client_protocol::{Error, v1::schema::Usage};
use futures_util::StreamExt;
use serde_json::{Map, Value};
use std::{sync::Arc, sync::Mutex, time::Duration};
use strands::{
    AfterModelCallEvent, AgentStreamEvent, BeforeModelCallEvent, CancelOptions, InvokeLimits,
    InvokeOptions,
    context_manager::ContextManagerStrategy,
    models::openai::{OpenAIApi, OpenAIClientConfig, OpenAIModel},
    models::streaming::Usage as ModelUsage,
    types::{ContentBlock, Message, Role},
    vended_plugins::todos::Todos,
};
use tokio::sync::watch;

use crate::{
    cost, error, mcp,
    progress::Progress,
    session,
    settings::{self, Api, Settings},
    tools,
};

pub const MODEL_OPTION: &str = "model";
const STOP_GRACE: Duration = Duration::from_secs(15);

#[derive(Clone)]
pub struct Shared {
    pub settings: Arc<Settings>,
    pub bench: Arc<tools::Workbench>,
    pub cancel: Arc<watch::Sender<u64>>,
}

#[derive(PartialEq)]
pub enum Phase {
    Starting,
    Ready,
    Open,
    Busy,
}

pub struct Meter {
    seen: ModelUsage,
    dollars: f64,
}

impl Meter {
    pub fn new() -> Arc<Mutex<Meter>> {
        Arc::new(Mutex::new(Meter {
            seen: ModelUsage::new(0, 0, 0),
            dollars: 0.0,
        }))
    }
}

pub struct Session {
    pub phase: Phase,
    pub id: String,
    pub resumed: bool,
    pub model: String,
    pub system_prompt: Option<String>,
    pub agent: Option<strands::Agent>,
    pub servers: Vec<String>,
    pub meter: Arc<Mutex<Meter>>,
}

impl Session {
    pub fn new(settings: &Settings) -> Session {
        Session {
            phase: Phase::Starting,
            id: String::new(),
            resumed: false,
            model: settings.models[0].id.clone(),
            system_prompt: None,
            agent: None,
            servers: vec![],
            meter: Meter::new(),
        }
    }
}

pub enum Report {
    Text {
        delta: String,
        another: bool,
    },
    ToolStarted {
        id: String,
        name: String,
        input: Value,
    },
    ToolEnded {
        id: String,
        failed: bool,
        output: String,
    },
    Plan(Vec<Todo>),
    Spent {
        used: u64,
        dollars: f64,
    },
}

pub struct Todo {
    pub content: String,
    pub state: TodoState,
}

pub enum TodoState {
    Pending,
    InProgress,
    Completed,
}

pub enum McpReply {
    Result(Value),
    Error(String),
    Unknown,
}

pub trait Wire: Clone + Send + Sync + 'static {
    fn report(&self, report: Report) -> Result<(), Error>;

    fn mcp(
        &self,
        server: String,
        request: String,
        method: String,
        params: Map<String, Value>,
    ) -> impl Future<Output = Result<McpReply, Error>> + Send;
}

async fn build_agent(
    shared: &Shared,
    model: &settings::Model,
    session: &Session,
) -> Result<strands::Agent, strands::Error> {
    let settings = &shared.settings;
    let config = OpenAIClientConfig::builder()
        .base_url(settings.base_url.clone())
        .build();
    let api = match settings.api {
        Api::Chat => OpenAIApi::Chat,
        Api::Responses => OpenAIApi::Responses,
    };
    let model = OpenAIModel::builder()
        .model_id(model.id.clone())
        .maybe_context_window_limit(model.context_window)
        .api(api)
        .api_key(settings.api_key.clone())
        .client_config(config)
        .build()?;
    let mut agent = strands::Agent::builder()
        .model(model)
        .context_manager(ContextManagerStrategy::Auto)
        .plugins([Todos::default()])
        .session_manager(session::manager(
            &settings.data_dir.join(session::FOLDER),
            &session.id,
        )?)
        .printer(false)
        .tools(shared.bench.tools())
        .build()?;
    agent.initialize().await?;
    if session.resumed {
        session::close_open_tool_calls(agent.messages_mut());
    }
    if let Some(text) = session.system_prompt.clone() {
        agent.set_system_prompt(Some(text.into()));
    }
    Ok(agent)
}

pub async fn take_agent(
    shared: &Shared,
    session: &mut Session,
) -> Result<(strands::Agent, settings::Model), Error> {
    let model = shared
        .settings
        .models
        .iter()
        .find(|m| m.id == session.model)
        .cloned()
        .expect("the selected model is configured");
    let agent = match session.agent.take() {
        Some(agent) => agent,
        None => {
            let agent = build_agent(shared, &model, session).await.map_err(|e| {
                error::failure(
                    "The agent cannot be built",
                    &e.to_string(),
                    &shared.settings.api_key,
                )
            })?;
            let mut meter = session.meter.lock().unwrap();
            meter.seen = ModelUsage::new(0, 0, 0);
            if let Ok(Some(dollars)) = agent.app_state().get::<f64>(session::COST_KEY) {
                meter.dollars = dollars;
            }
            agent
        }
    };
    Ok((agent, model))
}

pub async fn install<W: Wire>(
    shared: &Shared,
    agent: &mut strands::Agent,
    wire: W,
    servers: &[String],
    cancelled: &mut watch::Receiver<u64>,
) -> Result<bool, Error> {
    let installing = mcp::install(agent, wire, servers);
    let result = tokio::select! {
        result = installing => result,
        _ = cancelled.changed() => return Ok(false),
    };
    result.map_err(|reason| {
        error::failure(
            "The MCP tools cannot be used",
            &reason,
            &shared.settings.api_key,
        )
    })?;
    Ok(true)
}

async fn save(agent: &strands::Agent) {
    if let Some(manager) = agent.session_manager()
        && let Err(e) = manager.save_snapshot(agent.local(), true).await
    {
        eprintln!("The session cannot be saved: {e}");
    }
}

pub enum Ended {
    Answered(Option<Usage>),
    Cancelled,
}

pub enum Limit {
    Tokens,
    ModelCalls,
}

pub struct Failed {
    pub limit: Option<Limit>,
    pub refused: bool,
    pub error: Error,
}

impl From<Error> for Failed {
    fn from(error: Error) -> Failed {
        Failed {
            limit: None,
            refused: false,
            error,
        }
    }
}

pub type Steer = Arc<dyn Fn() -> Vec<String> + Send + Sync>;

fn append(messages: &mut Vec<Message>, texts: Vec<String>) {
    let blocks = texts.into_iter().map(ContentBlock::text);
    match messages.last_mut() {
        Some(last) if last.role == Role::User => last.content.extend(blocks),
        _ => messages.push(Message::new(Role::User, blocks.collect())),
    }
}

pub fn steering(agent: &strands::Agent, steer: Steer) -> strands::HookCleanup {
    let manager = agent.session_manager().cloned();
    agent.add_async_hook::<BeforeModelCallEvent<'_>>(move |event| {
        let (steer, manager) = (steer.clone(), manager.clone());
        Box::pin(async move {
            let texts = steer();
            if texts.is_empty() {
                return Ok(());
            }
            append(event.agent_mut().messages_mut(), texts);
            if let Some(manager) = manager
                && let Err(e) = manager.save_snapshot(event.agent(), true).await
            {
                eprintln!("The session cannot be saved: {e}");
            }
            Ok::<(), strands::Error>(())
        })
    })
}

pub async fn run<W: Wire>(
    shared: &Shared,
    agent: &mut strands::Agent,
    prompt: String,
    wire: W,
    model: settings::Model,
    meter: Arc<Mutex<Meter>>,
    cancelled: &mut watch::Receiver<u64>,
) -> Result<Ended, Failed> {
    let history = agent.messages().len();
    let ended = invoke(shared, agent, prompt, wire, model, meter, cancelled).await;
    if let Err(failed) = &ended {
        if failed.refused {
            agent.messages_mut().truncate(history);
        } else {
            close(agent.messages_mut(), &failed.error.message);
        }
        save(agent).await;
    }
    ended
}

fn close(messages: &mut Vec<Message>, reason: &str) {
    if messages.last().is_some_and(|last| last.role == Role::User) {
        messages.push(Message::new(
            Role::Assistant,
            vec![ContentBlock::text(reason)],
        ));
    }
}

fn refused(error: &strands::Error) -> bool {
    match error {
        strands::Error::ContextWindowOverflow(_) => true,
        strands::Error::Model(error) => {
            let message = error.to_string();
            ["400 ", "413 ", "422 "]
                .iter()
                .any(|status| message.starts_with(status))
        }
        _ => false,
    }
}

enum Stop {
    Cancelled,
    TimedOut,
}

async fn invoke<W: Wire>(
    shared: &Shared,
    agent: &mut strands::Agent,
    prompt: String,
    wire: W,
    model: settings::Model,
    meter: Arc<Mutex<Meter>>,
    cancelled: &mut watch::Receiver<u64>,
) -> Result<Ended, Failed> {
    let settings = &shared.settings;
    let options = InvokeOptions::builder()
        .limits(
            InvokeLimits::builder()
                .turns(u64::from(settings.max_model_calls))
                .build(),
        )
        .build();
    let before = agent.metrics().accumulated_usage;
    let hook_meter = meter.clone();
    let hook_wire = wire.clone();
    let hook = agent.add_hook(
        move |event: &mut AfterModelCallEvent<'_>| -> Result<(), strands::Error> {
            let now = event.agent().metrics().accumulated_usage;
            let mut meter = hook_meter.lock().unwrap();
            let Some(usage) = cost::turn_usage(meter.seen, now) else {
                return Ok(());
            };
            meter.seen = now;
            let Some(dollars) = cost::price(&model, &usage) else {
                return Ok(());
            };
            meter.dollars += dollars;
            event
                .agent()
                .app_state()
                .set(session::COST_KEY, meter.dollars)?;
            let used = usage.input_tokens
                + usage.cached_read_tokens.unwrap_or(0)
                + usage.cached_write_tokens.unwrap_or(0);
            hook_wire
                .report(Report::Spent {
                    used,
                    dollars: meter.dollars,
                })
                .map_err(strands::Error::other)
        },
    );
    let cancel = agent.cancel_handle();
    let mut stream = agent.stream_with(prompt, options);
    let deadline = tokio::time::sleep(settings.turn_timeout);
    tokio::pin!(deadline);
    let mut stopping: Option<Stop> = None;
    let mut give_up: Option<tokio::time::Instant> = None;
    let mut progress = Progress::default();
    let mut failure = None;
    let mut result = None;
    loop {
        tokio::select! {
            item = stream.next() => match item {
                None => break,
                Some(Err(e)) => {
                    failure = Some(e);
                    break;
                }
                Some(Ok(AgentStreamEvent::AgentResult(answer))) => result = Some(answer),
                Some(Ok(event)) => progress.report(&wire, event),
            },
            _ = &mut deadline, if stopping.is_none() => {
                stopping = Some(Stop::TimedOut);
                give_up = Some(tokio::time::Instant::now() + STOP_GRACE);
                cancel.cancel(CancelOptions::builder().message("The Turn took too long").build());
            }
            _ = cancelled.changed(), if stopping.is_none() => {
                stopping = Some(Stop::Cancelled);
                give_up = Some(tokio::time::Instant::now() + STOP_GRACE);
                cancel.cancel(CancelOptions::default());
            }
            _ = async { tokio::time::sleep_until(give_up.expect("armed")).await }, if give_up.is_some() => break,
        }
    }
    drop(stream);
    hook.remove();
    let key = &settings.api_key;
    match stopping {
        Some(Stop::Cancelled) => return Ok(Ended::Cancelled),
        Some(Stop::TimedOut) => {
            return Err(error::failure(
                "The Turn took too long",
                &format!(
                    "no answer within {} seconds",
                    settings.turn_timeout.as_secs()
                ),
                key,
            )
            .into());
        }
        None => {}
    }
    let answer = match (failure, result) {
        (Some(strands::Error::ModelThrottled(error)), _) => {
            eprintln!("Model rate limit: {}", error.message);
            return Err(error::rate_limit(&error.message).into());
        }
        (Some(e), _) => {
            let limit = matches!(e, strands::Error::MaxTokens(_)).then_some(Limit::Tokens);
            let refused = refused(&e);
            let error = error::failure("The model call failed", &e.to_string(), key);
            return Err(Failed {
                limit,
                refused,
                error,
            });
        }
        (None, Some(answer)) => answer,
        (None, None) => {
            return Err(error::failure(
                "The model call failed",
                "the agent ended without an answer",
                key,
            )
            .into());
        }
    };
    let stop_reason = answer.stop_reason();
    if stop_reason != strands::types::StopReason::EndTurn {
        let limit = match stop_reason {
            strands::types::StopReason::MaxTokens => Some(Limit::Tokens),
            strands::types::StopReason::LimitTurns => Some(Limit::ModelCalls),
            _ => None,
        };
        let error = error::failure(
            "The Turn ended before the model finished",
            &format!(
                "stop reason {:?}; a Turn may use at most {} model calls",
                stop_reason, settings.max_model_calls
            ),
            key,
        );
        return Err(Failed {
            limit,
            refused: false,
            error,
        });
    }
    let usage = answer
        .metrics()
        .and_then(|metrics| cost::turn_usage(before, metrics.accumulated_usage));
    Ok(Ended::Answered(usage))
}
