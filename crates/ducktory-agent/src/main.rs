use agent_client_protocol::{
    Agent, Client, Error, Stdio,
    schema::ProtocolVersion,
    v1::{
        ConnectionTo,
        schema::{
            AgentCapabilities, CancelNotification, ContentBlock, Cost, InitializeRequest,
            InitializeResponse, McpCapabilities, McpServer, McpServerAcpId, NewSessionRequest,
            NewSessionResponse, PromptRequest, PromptResponse, ResumeSessionRequest,
            ResumeSessionResponse, SessionCapabilities, SessionConfigKind, SessionConfigOption,
            SessionConfigOptionCategory, SessionConfigOptionValue, SessionConfigSelect,
            SessionConfigSelectOption, SessionId, SessionNotification, SessionResumeCapabilities,
            SessionSystemPromptCapabilities, SessionUpdate, SetSessionConfigOptionRequest,
            SetSessionConfigOptionResponse, StopReason, SystemPrompt, SystemPromptMode,
            UsageUpdate,
        },
    },
};
use std::{sync::Arc, sync::Mutex as StdMutex};
use strands::{
    AfterModelCallEvent, AgentStreamEvent, CancelOptions, InvokeLimits, InvokeOptions,
    context_manager::ContextManagerStrategy,
    models::openai::{OpenAIApi, OpenAIClientConfig, OpenAIModel},
    models::streaming::Usage as ModelUsage,
    vended_plugins::todos::Todos,
};
use tokio::sync::{Mutex, watch};

mod container;
mod cost;
mod error;
mod mcp;
mod progress;
mod session;
mod settings;
mod tools;

use futures_util::StreamExt;
use progress::{Progress, Stop};
use settings::{Api, Settings};
use std::time::Duration;

const MODEL_OPTION: &str = "model";
const STOP_GRACE: Duration = Duration::from_secs(15);

#[derive(PartialEq)]
enum Phase {
    Starting,
    Ready,
    Open,
    Busy,
}

struct Meter {
    seen: ModelUsage,
    dollars: f64,
}

struct Session {
    phase: Phase,
    id: String,
    resumed: bool,
    model: String,
    system_prompt: Option<String>,
    agent: Option<strands::Agent>,
    servers: Vec<McpServerAcpId>,
    meter: Arc<StdMutex<Meter>>,
}

async fn build_agent(
    settings: &Settings,
    bench: Arc<tools::Workbench>,
    model: &settings::Model,
    system_prompt: Option<String>,
    session_id: &str,
    resumed: bool,
) -> Result<strands::Agent, strands::Error> {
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
            session_id,
        )?)
        .printer(false)
        .tools(bench.tools())
        .build()?;
    agent.initialize().await?;
    if resumed {
        session::close_open_tool_calls(agent.messages_mut());
    }
    if let Some(text) = system_prompt {
        agent.set_system_prompt(Some(text.into()));
    }
    Ok(agent)
}

async fn save(agent: &strands::Agent) {
    if let Some(manager) = agent.session_manager()
        && let Err(e) = manager.save_snapshot(agent.local(), true).await
    {
        eprintln!("The session cannot be saved: {e}");
    }
}

fn open(
    slot: &mut Session,
    cwd: &std::path::Path,
    servers: Vec<McpServer>,
    system_prompt: Option<SystemPrompt>,
    id: String,
    resumed: bool,
) -> Result<(), Error> {
    if servers
        .iter()
        .any(|server| !matches!(server, McpServer::Acp(_)))
        || cwd.to_str() != Some("/workspace")
        || slot.phase != Phase::Ready
    {
        return Err(Error::invalid_params());
    }
    if let Some(instructions) = system_prompt {
        let [ContentBlock::Text(block)] = instructions.content.as_slice() else {
            return Err(Error::invalid_params());
        };
        if instructions.mode != SystemPromptMode::Append {
            return Err(Error::invalid_params());
        }
        slot.system_prompt = Some(block.text.clone());
    }
    for server in servers {
        if let McpServer::Acp(server) = server {
            slot.servers.push(server.server_id);
        }
    }
    slot.id = id;
    slot.resumed = resumed;
    slot.phase = Phase::Open;
    Ok(())
}

fn model_option(settings: &Settings, current: &str) -> SessionConfigOption {
    let options = settings
        .models
        .iter()
        .map(|model| SessionConfigSelectOption::new(model.id.clone(), model.id.clone()))
        .collect::<Vec<_>>();
    SessionConfigOption::new(
        MODEL_OPTION,
        "Model",
        SessionConfigKind::Select(SessionConfigSelect::new(current.to_owned(), options)),
    )
    .category(SessionConfigOptionCategory::Model)
}

enum Ended {
    Answered(Box<PromptResponse>),
    Cancelled,
}

#[allow(clippy::too_many_arguments)]
async fn run(
    settings: &Settings,
    agent: &mut strands::Agent,
    prompt: String,
    cx: ConnectionTo<Client>,
    session: SessionId,
    model: settings::Model,
    meter: Arc<StdMutex<Meter>>,
    cancelled: &mut watch::Receiver<u64>,
) -> Result<Ended, Error> {
    let options = InvokeOptions::builder()
        .limits(
            InvokeLimits::builder()
                .turns(u64::from(settings.max_model_calls))
                .build(),
        )
        .build();
    let before = agent.metrics().accumulated_usage;
    let hook_meter = meter.clone();
    let hook_session = session.clone();
    let hook_cx = cx.clone();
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
            let update = UsageUpdate::new(used, 0).cost(Cost::new(meter.dollars, "USD"));
            hook_cx
                .send_notification(SessionNotification::new(
                    hook_session.clone(),
                    SessionUpdate::UsageUpdate(update),
                ))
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
                Some(Ok(event)) => progress.report(&cx, &session, event),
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
            ));
        }
        None => {}
    }
    let answer = match (failure, result) {
        (Some(strands::Error::ModelThrottled(error)), _) => {
            eprintln!("Model rate limit: {}", error.message);
            return Err(error::rate_limit(&error.message));
        }
        (Some(e), _) => return Err(error::failure("The model call failed", &e.to_string(), key)),
        (None, Some(answer)) => answer,
        (None, None) => {
            return Err(error::failure(
                "The model call failed",
                "the agent ended without an answer",
                key,
            ));
        }
    };
    if answer.stop_reason() != strands::types::StopReason::EndTurn {
        return Err(error::failure(
            "The Turn ended before the model finished",
            &format!(
                "stop reason {:?}; a Turn may use at most {} model calls",
                answer.stop_reason(),
                settings.max_model_calls
            ),
            key,
        ));
    }
    let mut response = PromptResponse::new(StopReason::EndTurn);
    if let Some(metrics) = answer.metrics()
        && let Some(usage) = cost::turn_usage(before, metrics.accumulated_usage)
    {
        response = response.usage(usage);
    }
    Ok(Ended::Answered(Box::new(response)))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let settings = Arc::new(Settings::from_env()?);
    let bench = Arc::new(tools::Workbench {
        container: Arc::new(container::Container::connect(settings.container.clone())?),
    });
    let state = Arc::new(Mutex::new(Session {
        phase: Phase::Starting,
        id: String::new(),
        resumed: false,
        model: settings.models[0].id.clone(),
        system_prompt: None,
        agent: None,
        servers: vec![],
        meter: Arc::new(StdMutex::new(Meter {
            seen: ModelUsage::new(0, 0, 0),
            dollars: 0.0,
        })),
    }));
    let (cancel, _) = watch::channel(0u64);
    let cancel = Arc::new(cancel);
    let cancel_on_notification = cancel.clone();
    let cancel_state = state.clone();
    let initialize = state.clone();
    let new_session = state.clone();
    let configure = state.clone();
    let resume_session = state.clone();
    let new_settings = settings.clone();
    let resume_settings = settings.clone();
    let configure_settings = settings.clone();
    Agent
        .v1()
        .name("ducktory-agent")
        .on_receive_request(
            async move |_: InitializeRequest, responder, _cx| {
                let mut slot = initialize.lock().await;
                if slot.phase != Phase::Starting {
                    return responder.respond_with_error(Error::invalid_params());
                }
                slot.phase = Phase::Ready;
                responder.respond(
                    InitializeResponse::new(ProtocolVersion::V1).agent_capabilities(
                        AgentCapabilities::new()
                            .session_capabilities(
                                SessionCapabilities::new()
                                    .resume(SessionResumeCapabilities::new())
                                    .system_prompt(SessionSystemPromptCapabilities::new()),
                            )
                            .mcp_capabilities(McpCapabilities::new().acp(true)),
                    ),
                )
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |r: NewSessionRequest, responder, _cx| {
                let mut slot = new_session.lock().await;
                let id = session::new_id();
                if let Err(e) = open(
                    &mut slot,
                    &r.cwd,
                    r.mcp_servers,
                    r.system_prompt,
                    id.clone(),
                    false,
                ) {
                    return responder.respond_with_error(e);
                }
                responder.respond(
                    NewSessionResponse::new(SessionId::new(id))
                        .config_options(vec![model_option(&new_settings, &slot.model)]),
                )
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |r: ResumeSessionRequest, responder, _cx| {
                let mut slot = resume_session.lock().await;
                let id = r.session_id.to_string();
                if !session::exists(&resume_settings.data_dir.join(session::FOLDER), &id) {
                    return responder.respond_with_error(Error::invalid_params());
                }
                if let Err(e) = open(&mut slot, &r.cwd, r.mcp_servers, r.system_prompt, id, true) {
                    return responder.respond_with_error(e);
                }
                responder.respond(
                    ResumeSessionResponse::new()
                        .config_options(vec![model_option(&resume_settings, &slot.model)]),
                )
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |r: SetSessionConfigOptionRequest, responder, _cx| {
                let mut slot = configure.lock().await;
                let SessionConfigOptionValue::ValueId { value } = &r.value else {
                    return responder.respond_with_error(Error::invalid_params());
                };
                let value = value.to_string();
                let unchanged = value == slot.model;
                if r.session_id.to_string() != slot.id
                    || r.config_id.to_string() != MODEL_OPTION
                    || !matches!(slot.phase, Phase::Open | Phase::Busy)
                    || !configure_settings.models.iter().any(|m| m.id == value)
                    || (!unchanged && (slot.phase != Phase::Open || slot.agent.is_some()))
                {
                    return responder.respond_with_error(Error::invalid_params());
                }
                slot.model = value;
                responder.respond(SetSessionConfigOptionResponse::new(vec![model_option(
                    &configure_settings,
                    &slot.model,
                )]))
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |r: PromptRequest, responder, cx: ConnectionTo<Client>| {
                let [ContentBlock::Text(prompt)] = r.prompt.as_slice() else {
                    return responder.respond_with_error(Error::invalid_params());
                };
                let mut slot = state.lock().await;
                if r.session_id.to_string() != slot.id || slot.phase != Phase::Open {
                    return responder.respond_with_error(Error::invalid_params());
                }
                let model = settings
                    .models
                    .iter()
                    .find(|m| m.id == slot.model)
                    .cloned()
                    .expect("the selected model is configured");
                let mut agent = match slot.agent.take() {
                    Some(agent) => agent,
                    None => match build_agent(
                        &settings,
                        bench.clone(),
                        &model,
                        slot.system_prompt.clone(),
                        &slot.id,
                        slot.resumed,
                    )
                    .await
                    {
                        Ok(agent) => {
                            if let Ok(Some(dollars)) =
                                agent.app_state().get::<f64>(session::COST_KEY)
                            {
                                slot.meter.lock().unwrap().dollars = dollars;
                            }
                            agent
                        }
                        Err(e) => {
                            return responder.respond_with_error(error::failure(
                                "The agent cannot be built",
                                &e.to_string(),
                                &settings.api_key,
                            ));
                        }
                    },
                };
                slot.phase = Phase::Busy;
                let servers = std::mem::take(&mut slot.servers);
                let meter = slot.meter.clone();
                let session = state.clone();
                let settings = settings.clone();
                drop(slot);
                let prompt = prompt.text.clone();
                let mut cancelled = cancel.subscribe();
                cancelled.borrow_and_update();
                cx.clone().spawn(async move {
                    let mut installed = servers.is_empty();
                    let outcome = async {
                        if !installed {
                            let installing = mcp::install(&mut agent, cx.clone(), &servers);
                            let result = tokio::select! {
                                result = installing => result,
                                _ = cancelled.changed() => return Ok(Ended::Cancelled),
                            };
                            result.map_err(|reason| {
                                error::failure(
                                    "The MCP tools cannot be used",
                                    &reason,
                                    &settings.api_key,
                                )
                            })?;
                            installed = true;
                        }
                        let history = agent.messages().len();
                        let ended = run(
                            &settings,
                            &mut agent,
                            prompt,
                            cx.clone(),
                            r.session_id.clone(),
                            model,
                            meter,
                            &mut cancelled,
                        )
                        .await;
                        if !matches!(ended, Ok(Ended::Answered(..) | Ended::Cancelled)) {
                            agent.messages_mut().truncate(history);
                            save(&agent).await;
                        }
                        ended
                    }
                    .await;
                    let mut slot = session.lock().await;
                    slot.agent = Some(agent);
                    slot.phase = Phase::Open;
                    if installed {
                        slot.servers.clear();
                    } else {
                        slot.servers = servers;
                    }
                    drop(slot);
                    match outcome {
                        Ok(Ended::Answered(response)) => responder.respond(*response),
                        Ok(Ended::Cancelled) => {
                            responder.respond(PromptResponse::new(StopReason::Cancelled))
                        }
                        Err(e) => responder.respond_with_error(e),
                    }
                })
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_notification(
            async move |n: CancelNotification, _cx| {
                if n.session_id.to_string() == cancel_state.lock().await.id {
                    cancel_on_notification.send_modify(|count| *count += 1);
                }
                Ok(())
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .connect_to(Stdio::new())
        .await?;
    Ok(())
}
